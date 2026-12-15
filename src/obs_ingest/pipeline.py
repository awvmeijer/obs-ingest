"""The Beam pipeline: raw station files in, one clean Parquet file per partition out.

Shape of the graph:

    inventory (driver)            list the source, pin checksums, pick partitions to rebuild
      -> Create                   one element per input file (metadata only, a few hundred bytes)
      -> GroupByKey               group file metadata by (year, bucket)
      -> ProcessPartition         fetch, parse, dedup, quality control, write one Parquet file
           -> training samples    fixed-length windows per station, split by station
           -> dead letters        rows that could not be parsed, with the reason
           -> summaries           row counts, flag counts, checksums
      -> ToList -> Finalise       exact row accounting, then the run manifest

Design note. The shuffle (GroupByKey) moves file metadata, never observation rows. The source
is already split by station and year, and every step that needs neighbouring rows (dedup,
spike and flatline checks) needs them per station. So the heavy data stays inside one worker
call per partition and the shuffle stays tiny. A partition is a pure function of its input
files, which is what makes reruns and retries safe.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import logging
import os
import subprocess
import sys
import time
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import apache_beam as beam
import pyarrow as pa
import pyarrow.parquet as pq
from apache_beam.io.filesystems import FileSystems
from apache_beam.metrics.metric import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, PortableOptions
from apache_beam.transforms import combiners

from obs_ingest import __version__, inventory
from obs_ingest.adapters import isd_global_hourly
from obs_ingest.adapters.base import ParseResult
from obs_ingest.inventory import SourceFile
from obs_ingest.sources import read_file
from obs_ingest.transforms.dedup import dedup_hourly
from obs_ingest.transforms.qc import apply_qc, flag_counts
from obs_ingest.transforms.window import (
    COVERAGE_LABELS,
    SPLITS,
    TRAIN_VARIABLES,
    WindowConfig,
    build_windows,
    finish_moments,
)

log = logging.getLogger("obs_ingest")

DEAD = "dead"
FileElement = tuple[str, int, str]  # key, size, etag
COUNT_FIELDS = ("rows_in", "rows_out", "rows_extra_reports", "rows_summary", "rows_dead")


class IngestOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser: Any) -> None:
        parser.add_argument(
            "--source",
            default="https://noaa-global-hourly-pds.s3.amazonaws.com",
            help="Source root: a public bucket URL or a local folder with <year>/<station>.csv",
        )
        # Not marked required here: Beam parses every registered options class in every
        # pipeline of the process, so a required flag would break the other pipelines.
        parser.add_argument("--years", default=None, help="2024, 2020-2024 or 1999,2024")
        parser.add_argument("--output", default=None, help="Output root, local path or gs:// URL")
        parser.add_argument("--buckets", type=int, default=64, help="Partitions per year")
        parser.add_argument("--state", default=None, help="Inventory state file (local path)")
        parser.add_argument("--limit_files", type=int, default=0, help="Sample: first N files only")
        parser.add_argument("--fetch_threads", type=int, default=8, help="Downloads per worker")
        parser.add_argument("--force", action="store_true", help="Ignore state, rebuild everything")
        parser.add_argument("--run_id", default=None, help="Run name, default is a timestamp")
        parser.add_argument(
            "--window_hours",
            type=int,
            default=72,
            help="Length of one training sample in hours. 0 skips the training layer",
        )
        parser.add_argument(
            "--window_min_coverage",
            type=float,
            default=0.9,
            help="Share of hours in a sample that must have a usable temperature",
        )


def parse_years(text: str) -> list[int]:
    years: set[int] = set()
    for part in text.split(","):
        part = part.strip()
        if "-" in part:
            lo, hi = part.split("-", 1)
            years.update(range(int(lo), int(hi) + 1))
        elif part:
            years.add(int(part))
    return sorted(years)


def partition_path(output: str, year: int, bucket: int) -> str:
    return FileSystems.join(output, "analysis", f"year={year}", f"bucket={bucket:03d}.parquet")


def training_path(output: str, split: str, year: int, bucket: int) -> str:
    return FileSystems.join(
        output, "training", f"split={split}", f"year={year}", f"bucket={bucket:03d}.parquet"
    )


def table_to_parquet_bytes(table: pa.Table) -> bytes:
    """Serialise deterministically: same table and same pyarrow version give the same bytes."""
    sink = io.BytesIO()
    pq.write_table(
        table,
        sink,
        compression="zstd",
        row_group_size=200_000,
        use_dictionary=["station_id", "report_type", "source_file"],
        write_statistics=True,
    )
    return sink.getvalue()


def samples_to_parquet_bytes(table: pa.Table) -> bytes:
    """Training samples: small row groups, so a loader can read a batch without a whole file."""
    sink = io.BytesIO()
    pq.write_table(
        table,
        sink,
        compression="zstd",
        row_group_size=512,
        use_dictionary=["station_id"],
        write_statistics=False,
    )
    return sink.getvalue()


def remove_if_present(path: str) -> None:
    if FileSystems.exists(path):
        FileSystems.delete([path])


def write_atomic(path: str, data: bytes) -> None:
    """Write to a temporary name, then rename. A reader never sees a half-written file."""
    tmp = path + ".tmp"
    with FileSystems.create(tmp) as fh:
        fh.write(data)
    if FileSystems.exists(path):
        FileSystems.delete([path])
    FileSystems.rename([tmp], [path])


class ProcessPartition(beam.DoFn):
    """Build one output partition from its input files.

    Safe to retry: the output path is fixed by the partition, the write is atomic, and the
    result depends only on the pinned input files.
    """

    def __init__(
        self,
        source: str,
        output: str,
        fetch_threads: int = 8,
        windows: WindowConfig | None = None,
    ) -> None:
        self.source = source
        self.output = output
        self.fetch_threads = fetch_threads
        self.windows = windows
        self.c_rows_in = Metrics.counter("obs_ingest", "rows_in")
        self.c_rows_out = Metrics.counter("obs_ingest", "rows_out")
        self.c_rows_dead = Metrics.counter("obs_ingest", "rows_dead")
        self.c_bytes_in = Metrics.counter("obs_ingest", "bytes_in")

    def process(
        self, element: tuple[tuple[int, int], Iterable[FileElement | None]]
    ) -> Iterator[Any]:
        (year, bucket), raw_files = element
        files = sorted(
            SourceFile(key=f[0], size=f[1], etag=f[2]) for f in raw_files if f is not None
        )
        started = time.monotonic()

        # Fetching is the slow part and is network-bound, so files are fetched and parsed on
        # a few threads. pyarrow releases the GIL while it parses. Results come back in file
        # order, so the output does not depend on which download finishes first.
        def fetch_and_parse(f: SourceFile) -> tuple[int, ParseResult]:
            data = read_file(self.source, f)
            return len(data), isd_global_hourly.parse(data, f.key)

        tables: list[pa.Table] = []
        rows_in = rows_summary = rows_dead = bytes_in = 0
        with ThreadPoolExecutor(max_workers=self.fetch_threads) as pool:
            for size, parsed in pool.map(fetch_and_parse, files):
                bytes_in += size
                rows_in += parsed.rows_in
                rows_summary += parsed.summary_rows
                rows_dead += len(parsed.dead)
                for d in parsed.dead:
                    yield beam.pvalue.TaggedOutput(DEAD, json.dumps(d.as_dict(), sort_keys=True))
                if parsed.table.num_rows:
                    tables.append(parsed.table)

        path = partition_path(self.output, year, bucket)
        final: pa.Table | None = None
        if tables:
            merged = pa.concat_tables(tables)
            deduped, extra = dedup_hourly(merged)
            final = apply_qc(deduped)
            payload = table_to_parquet_bytes(final)
            write_atomic(path, payload)
            sha = hashlib.sha256(payload).hexdigest()
            out_bytes = len(payload)
            flags = flag_counts(final)
            rows_out = final.num_rows
            stations = len(set(final["station_id"].unique().to_pylist()))
        else:
            # Every file is gone or empty: the partition must not keep stale output.
            remove_if_present(path)
            extra = rows_out = out_bytes = stations = 0
            sha = ""
            flags = {}

        training = self.write_training(final, year, bucket) if self.windows else None

        self.c_rows_in.inc(rows_in)
        self.c_rows_out.inc(rows_out)
        self.c_rows_dead.inc(rows_dead)
        self.c_bytes_in.inc(bytes_in)

        yield {
            "year": year,
            "bucket": bucket,
            "inputs": [[f.key, f.etag] for f in files],
            "files_in": len(files),
            "bytes_in": bytes_in,
            "rows_in": rows_in,
            "rows_out": rows_out,
            "rows_extra_reports": extra,
            "rows_summary": rows_summary,
            "rows_dead": rows_dead,
            "stations": stations,
            "flags": flags,
            "output": path if rows_out else None,
            "output_bytes": out_bytes,
            "output_sha256": sha,
            "training": training,
            "seconds": round(time.monotonic() - started, 3),
        }

    def write_training(self, final: pa.Table | None, year: int, bucket: int) -> dict[str, Any]:
        """Cut the partition into training samples, one file per split.

        Same rules as the analysis file: fixed paths, atomic writes, and a split that ends up
        with no samples must not keep an old file.
        """
        assert self.windows is not None
        samples: dict[str, int] = {}
        sha: dict[str, str] = {}
        out_bytes = 0
        result = build_windows(final, year, self.windows) if final is not None else None
        for split in SPLITS:
            path = training_path(self.output, split, year, bucket)
            table = result.tables[split] if result else None
            if table is None or table.num_rows == 0:
                remove_if_present(path)
                samples[split] = 0
                continue
            payload = samples_to_parquet_bytes(table)
            write_atomic(path, payload)
            samples[split] = table.num_rows
            sha[split] = hashlib.sha256(payload).hexdigest()
            out_bytes += len(payload)
        return {
            "windows_possible": result.windows_possible if result else 0,
            "windows_kept": result.windows_kept if result else 0,
            "samples": samples,
            "output_bytes": out_bytes,
            "output_sha256": sha,
            "moments": {v: list(m) for v, m in result.moments.items()} if result else {},
            "coverage_counts": result.coverage_counts if result else [0] * len(COVERAGE_LABELS),
        }


def merge_training(
    parts: list[dict[str, Any]], windows: WindowConfig | None
) -> dict[str, Any] | None:
    """Add up the training layer over partitions, including the normalisation statistics.

    Mean and standard deviation come from count, sum and sum of squares over the train split
    only, so validation and test data never leak into the normalisation.
    """
    if windows is None:
        return None
    done = [p["training"] for p in parts if p.get("training")]
    moments = {v: (0, 0.0, 0.0) for v in TRAIN_VARIABLES}
    for t in done:
        for v, (count, total, squares) in t["moments"].items():
            c, s, q = moments[v]
            moments[v] = (c + count, s + total, q + squares)
    kept = sum(t["windows_kept"] for t in done)
    if kept != sum(sum(t["samples"].values()) for t in done):
        raise RuntimeError("training samples written do not add up to windows kept")
    return {
        "window_hours": windows.hours,
        "stride_hours": windows.stride,
        "min_coverage": windows.min_coverage,
        "exclude_flags": windows.exclude_flags,
        "variables": list(TRAIN_VARIABLES),
        "windows_possible": sum(t["windows_possible"] for t in done),
        "windows_kept": kept,
        "samples": {s: sum(t["samples"][s] for t in done) for s in SPLITS},
        "output_bytes": sum(t["output_bytes"] for t in done),
        "moments": {v: list(m) for v, m in moments.items()},
        "coverage": {
            label: sum(t["coverage_counts"][i] for t in done)
            for i, label in enumerate(COVERAGE_LABELS)
        },
        "normalisation": finish_moments(moments),
    }


def check_accounting(row: dict[str, Any]) -> bool:
    return bool(
        row["rows_in"]
        == row["rows_out"] + row["rows_extra_reports"] + row["rows_summary"] + row["rows_dead"]
    )


def build_manifest(summaries: list[dict[str, Any]], context: dict[str, Any]) -> dict[str, Any]:
    """Merge partition summaries into the run manifest and enforce exact row accounting."""
    parts = sorted(summaries, key=lambda s: (s["year"], s["bucket"]))
    totals: dict[str, Any] = {k: sum(p[k] for p in parts) for k in COUNT_FIELDS}
    totals["files_in"] = sum(p["files_in"] for p in parts)
    totals["bytes_in"] = sum(p["bytes_in"] for p in parts)
    totals["output_bytes"] = sum(p["output_bytes"] for p in parts)
    totals["partitions"] = len(parts)

    flags: dict[str, dict[str, int]] = {}
    for p in parts:
        for variable, counts in p["flags"].items():
            agg = flags.setdefault(variable, {})
            for name, value in counts.items():
                agg[name] = agg.get(name, 0) + value

    training = merge_training(parts, context.get("windows"))

    bad = [(p["year"], p["bucket"]) for p in parts if not check_accounting(p)]
    if bad or not check_accounting(totals):
        raise RuntimeError(f"row accounting failed for partitions {bad}; totals {totals}")

    timing = {f"{p['year']}/{p['bucket']:03d}": p["seconds"] for p in parts}
    content = {
        "schema_version": 2,
        "source": context["source"],
        "years": context["years"],
        "buckets_per_year": context["buckets"],
        "code_version": __version__,
        "code_commit": context["code_commit"],
        "pyarrow_version": pa.__version__,
        "totals": totals,
        "flags": flags,
        "training": training,
        "partitions": [{k: v for k, v in p.items() if k != "seconds"} for p in parts],
    }
    digest = hashlib.sha256(json.dumps(content, sort_keys=True).encode("utf-8")).hexdigest()
    return {
        "run": {
            "run_id": context["run_id"],
            "started_at": context["started_at"],
            "runner": context["runner"],
            "beam_version": beam.__version__,
            "partition_seconds": timing,
            "content_sha256": digest,
        },
        "content": content,
    }


def write_manifest(summaries: list[dict[str, Any]], context: dict[str, Any]) -> dict[str, Any]:
    manifest = build_manifest(summaries, context)
    path = FileSystems.join(context["output"], "_runs", context["run_id"], "manifest.json")
    write_atomic(path, json.dumps(manifest, indent=1, sort_keys=True).encode("utf-8"))
    return manifest["content"]["totals"]


def code_commit() -> str:
    if os.environ.get("GITHUB_SHA"):
        return os.environ["GITHUB_SHA"]
    try:
        here = os.path.dirname(os.path.abspath(__file__))
        return subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=here, capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def build_graph(
    p: beam.Pipeline, plan: dict[inventory.Partition, list[SourceFile]], context: dict[str, Any]
) -> None:
    # One element per input file. A partition whose files are all gone still gets one
    # element (with no file), so that it runs and removes its stale output.
    elements: list[tuple[inventory.Partition, FileElement | None]] = []
    for part, files in sorted(plan.items()):
        if files:
            elements.extend((part, (f.key, f.size, f.etag)) for f in files)
        else:
            elements.append((part, None))

    grouped = p | "Files" >> beam.Create(elements) | "GroupByPartition" >> beam.GroupByKey()

    results = grouped | "ProcessPartition" >> beam.ParDo(
        ProcessPartition(
            context["source"], context["output"], context["fetch_threads"], context.get("windows")
        )
    ).with_outputs(DEAD, main="summary")
    dead_path = FileSystems.join(context["output"], "_runs", context["run_id"], "dead_letter")
    _ = results[DEAD] | "WriteDeadLetters" >> beam.io.WriteToText(
        dead_path, file_name_suffix=".jsonl", num_shards=1, shard_name_template=""
    )
    _ = (
        results.summary
        | "CollectSummaries" >> combiners.ToList()
        | "Finalise" >> beam.Map(write_manifest, context)
    )


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    options = PipelineOptions(argv)
    opts = options.view_as(IngestOptions)
    if not opts.years or not opts.output:
        raise SystemExit("obs-ingest: --years and --output are required")
    years = parse_years(opts.years)
    output = opts.output.rstrip("/")
    if "://" not in output:
        output = os.path.abspath(output)
    state_path = opts.state or (
        os.path.join(output, "_state", "inventory.jsonl") if "://" not in output else None
    )

    started = dt.datetime.now(dt.timezone.utc)
    run_id = opts.run_id or started.strftime("%Y%m%dT%H%M%SZ")

    log.info("listing %s for years %s", opts.source, opts.years)
    files = inventory.list_source(opts.source, years)
    if opts.limit_files:
        files = files[: opts.limit_files]
    log.info("found %d files, %.2f GB", len(files), sum(f.size for f in files) / 1e9)

    all_previous = inventory.load_state(state_path)
    in_scope = {k: v for k, v in all_previous.items() if int(k.split("/", 1)[0]) in years}
    previous = {} if opts.force else in_scope
    plan = inventory.plan_partitions(files, previous, opts.buckets)
    n_files = sum(len(v) for v in plan.values())
    log.info("%d partitions to build from %d files", len(plan), n_files)
    if not plan:
        log.info("nothing changed since the last run, nothing to do")
        return 0

    context = {
        "source": opts.source,
        "output": output,
        "years": years,
        "buckets": opts.buckets,
        "fetch_threads": opts.fetch_threads,
        "run_id": run_id,
        "started_at": started.isoformat(timespec="seconds"),
        "runner": options.get_all_options().get("runner") or "DirectRunner",
        "code_commit": code_commit(),
        "windows": (
            WindowConfig(
                hours=opts.window_hours,
                stride=opts.window_hours,
                min_coverage=opts.window_min_coverage,
            )
            if opts.window_hours > 0
            else None
        ),
    }
    # Beam's portable runners (the local Prism runner included) give up on the job's state
    # stream after --job_server_timeout seconds, 300 by default, which kills any run longer
    # than five minutes. Raise it unless the caller set their own value.
    portable = options.view_as(PortableOptions)
    if portable.job_server_timeout == 300:
        portable.job_server_timeout = 24 * 3600

    wall = time.monotonic()
    with beam.Pipeline(options=options) as p:
        build_graph(p, plan, context)
    wall = time.monotonic() - wall

    if state_path:
        other_years = [
            SourceFile(key=k, size=0, etag=v) for k, v in all_previous.items() if k not in in_scope
        ]
        inventory.save_state(state_path, [*other_years, *files])

    manifest_path = FileSystems.join(output, "_runs", run_id, "manifest.json")
    with FileSystems.open(manifest_path) as fh:
        totals = json.loads(fh.read())["content"]["totals"]
    gb = totals["bytes_in"] / 1e9
    log.info(
        "done in %.1f s: %d files, %.2f GB, %d rows in, %d rows out, %d extra reports, "
        "%d summary rows, %d dead letters. %.1f MB/s, %.0f rows/s",
        wall,
        totals["files_in"],
        gb,
        totals["rows_in"],
        totals["rows_out"],
        totals["rows_extra_reports"],
        totals["rows_summary"],
        totals["rows_dead"],
        totals["bytes_in"] / 1e6 / wall,
        totals["rows_in"] / wall,
    )
    log.info("manifest: %s", manifest_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
