"""Daily pipeline for the Singapore real-time feed: raw response pages in, one file per day out.

    obs-singapore --raw raw/ --output out/ --dates 2026-12-12,2026-12-13

The raw folder holds the pages as fetched: <variable>/<date>/page-NNN.json. Each day is
assembled by the adapter, then goes through the same dedup and quality control as the
first provider and is written in the same output schema.

Increments. A day is rebuilt only when its readings changed. The fingerprint is taken over
the parsed readings, not the raw bytes, so a different page split of the same data is not a
change, and a late or corrected reading is.

Shape of the graph:

    Create(days) -> ProcessDay -> summaries -> ToList -> Finalise (accounting, manifest, state)
                         \\-> dead letters
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import logging
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import apache_beam as beam
import numpy as np
from apache_beam.io.filesystems import FileSystems
from apache_beam.options.pipeline_options import PipelineOptions, PortableOptions
from apache_beam.transforms import combiners

from obs_ingest import __version__
from obs_ingest.adapters import singapore_realtime as sg
from obs_ingest.pipeline import code_commit, table_to_parquet_bytes, write_atomic
from obs_ingest.transforms.dedup import dedup_hourly
from obs_ingest.transforms.qc import apply_qc, flag_counts

log = logging.getLogger("obs_ingest.singapore")

DEAD = "dead"
PROVIDER = "providers/singapore"
SGT = dt.timezone(dt.timedelta(hours=8))
READING_FIELDS = (
    "readings_in",
    "readings_used",
    "readings_duplicate",
    "readings_rain_incomplete",
    "readings_next_day",
    "readings_dead",
)


def day_start(date: str) -> int:
    """Midnight Singapore time at the start of `date`, as epoch seconds."""
    return int(dt.datetime.fromisoformat(date).replace(tzinfo=SGT).timestamp())


def previous_date(date: str) -> str:
    return (dt.date.fromisoformat(date) - dt.timedelta(days=1)).isoformat()


def day_path(output: str, date: str) -> str:
    return FileSystems.join(output, PROVIDER, "analysis", f"date={date}.parquet")


def list_pages(raw: Path, date: str, variables: tuple[str, ...]) -> list[str]:
    files: list[str] = []
    for variable in variables:
        files.extend(str(p) for p in sorted((raw / variable / date).glob("page-*.json")))
    return files


def fingerprint(pages: list[sg.Page], carried: list[sg.Page]) -> str:
    """Checksum of everything the day's output depends on, independent of page layout."""
    digest = hashlib.sha256()
    for label, group in (("day", pages), ("carried", carried)):
        for variable in (*sg.MINUTE_VARIABLES, sg.RAIN):
            chosen = [p for p in group if p.variable == variable]
            stations = np.array([s for p in chosen for s in p.stations], dtype=object)
            seconds = np.array([t for p in chosen for t in p.seconds], dtype="int64")
            values = np.array([v for p in chosen for v in p.values], dtype="float64")
            order = np.lexsort((values, seconds, stations))
            digest.update(f"{label}/{variable}/{len(order)}\n".encode())
            digest.update("\n".join(stations[order].tolist()).encode())
            digest.update(seconds[order].tobytes())
            digest.update(values[order].tobytes())
        digest.update(str(sum(len(p.dead) for p in group)).encode())
    return digest.hexdigest()


class ProcessDay(beam.DoFn):
    """Build one day. Safe to retry: fixed output path, atomic write, pure function of pages."""

    def __init__(self, raw: str, output: str, force: bool, trust_state: bool = False) -> None:
        self.raw = raw
        self.output = output
        self.force = force
        self.trust_state = trust_state

    def process(self, element: tuple[str, str | None]) -> Iterator[Any]:
        date, known = element
        started = time.monotonic()
        raw = Path(self.raw)
        files = list_pages(raw, date, (*sg.MINUTE_VARIABLES, sg.RAIN))
        carried_files = list_pages(raw, previous_date(date), (sg.RAIN,))

        def load(path: str) -> sg.Page:
            return sg.parse_page(Path(path).read_bytes(), str(Path(path).relative_to(raw)))

        pages = [load(f) for f in files]
        carried = [load(f) for f in carried_files]
        mark = fingerprint(pages, carried)
        summary: dict[str, Any] = {
            "date": date,
            "pages": len(files),
            "carried_rain_pages": len(carried_files),
            "fingerprint": mark,
        }
        if not files:
            yield {**summary, "status": "no_input"}
            return
        present = self.trust_state or FileSystems.exists(day_path(self.output, date))
        if mark == known and not self.force and present:
            yield {**summary, "status": "unchanged"}
            return

        day = sg.combine_day(pages, f"singapore/{date}", day_start(date), carried)
        for d in day.dead:
            yield beam.pvalue.TaggedOutput(DEAD, json.dumps(d.as_dict(), sort_keys=True))
        deduped, extra = dedup_hourly(day.table)
        final = apply_qc(deduped)
        payload = table_to_parquet_bytes(final)
        write_atomic(day_path(self.output, date), payload)
        yield {
            **summary,
            "status": "rebuilt" if known else "new",
            "readings_in": day.readings_in,
            "readings_used": day.readings_used,
            "readings_duplicate": day.readings_duplicate,
            "readings_rain_incomplete": day.readings_rain_incomplete,
            "readings_next_day": day.readings_next_day,
            "readings_dead": len(day.dead),
            "rows_assembled": day.table.num_rows,
            "rows_out": final.num_rows,
            "rows_extra_reports": extra,
            "stations": len(set(final["station_id"].unique().to_pylist())),
            "flags": flag_counts(final),
            "inputs": [
                [str(Path(f).relative_to(raw)), hashlib.md5(Path(f).read_bytes()).hexdigest()]  # noqa: S324
                for f in (*files, *carried_files)
            ],
            "output_bytes": len(payload),
            "output_sha256": hashlib.sha256(payload).hexdigest(),
            "seconds": round(time.monotonic() - started, 3),
        }


def check_day(day: dict[str, Any]) -> bool:
    readings = day["readings_in"] == sum(day[k] for k in READING_FIELDS[1:])
    rows = day["rows_assembled"] == day["rows_out"] + day["rows_extra_reports"]
    return bool(readings and rows)


def build_manifest(summaries: list[dict[str, Any]], context: dict[str, Any]) -> dict[str, Any]:
    days = sorted(summaries, key=lambda s: s["date"])
    built = [d for d in days if d["status"] in ("new", "rebuilt")]
    bad = [d["date"] for d in built if not check_day(d)]
    if bad:
        raise RuntimeError(f"accounting failed for days {bad}")
    count_fields = (*READING_FIELDS, "rows_assembled", "rows_out", "rows_extra_reports")
    return {
        "run": {
            "run_id": context["run_id"],
            "started_at": context["started_at"],
            "runner": context["runner"],
            "beam_version": beam.__version__,
        },
        "content": {
            "provider": sg.name,
            "code_version": __version__,
            "code_commit": context["code_commit"],
            "status": {
                s: sum(d["status"] == s for d in days) for s in sorted({d["status"] for d in days})
            },
            "totals": {k: sum(d[k] for d in built) for k in count_fields},
            "days": [{k: v for k, v in d.items() if k != "seconds"} for d in days],
        },
    }


def finalise(summaries: list[dict[str, Any]], context: dict[str, Any]) -> None:
    manifest = build_manifest(summaries, context)
    root = FileSystems.join(context["output"], PROVIDER)
    path = FileSystems.join(root, "_runs", context["run_id"], "manifest.json")
    write_atomic(path, json.dumps(manifest, indent=1, sort_keys=True).encode("utf-8"))
    # The state is written last and only after the accounting passed.
    state = dict(context["state"])
    state.update({d["date"]: d["fingerprint"] for d in summaries if d["status"] != "no_input"})
    state_path = FileSystems.join(root, "_state", "days.json")
    write_atomic(state_path, json.dumps(state, indent=1, sort_keys=True).encode("utf-8"))


def load_state(output: str) -> dict[str, str]:
    path = Path(output) / PROVIDER / "_state" / "days.json"
    return json.loads(path.read_text()) if path.exists() else {}


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--raw", required=True, help="Folder with the fetched pages")
    ap.add_argument("--output", required=True, help="Output root (local)")
    ap.add_argument("--dates", required=True, help="Days to consider, comma separated")
    ap.add_argument("--force", action="store_true", help="Rebuild even when nothing changed")
    ap.add_argument(
        "--trust_state",
        action="store_true",
        help="Skip a day the state knows even if its file is not on this disk (it is published)",
    )
    ap.add_argument("--run_id", default=None)
    args, beam_args = ap.parse_known_args(argv)

    started = dt.datetime.now(dt.timezone.utc)
    output = str(Path(args.output).resolve())
    state = load_state(output)
    dates = sorted({d.strip() for d in args.dates.split(",") if d.strip()})
    context: dict[str, Any] = {
        "output": output,
        "run_id": args.run_id or started.strftime("%Y%m%dT%H%M%SZ"),
        "started_at": started.isoformat(timespec="seconds"),
        "code_commit": code_commit(),
        "state": state,
    }
    options = PipelineOptions(beam_args)
    context["runner"] = options.get_all_options().get("runner") or "DirectRunner"
    portable = options.view_as(PortableOptions)
    if portable.job_server_timeout == 300:
        portable.job_server_timeout = 24 * 3600

    with beam.Pipeline(options=options) as p:
        results = (
            p
            | "Days" >> beam.Create([(d, state.get(d)) for d in dates])
            | "ProcessDay"
            >> beam.ParDo(
                ProcessDay(str(Path(args.raw).resolve()), output, args.force, args.trust_state)
            ).with_outputs(DEAD, main="summary")
        )
        dead_path = FileSystems.join(output, PROVIDER, "_runs", context["run_id"], "dead_letter")
        _ = results[DEAD] | "WriteDeadLetters" >> beam.io.WriteToText(
            dead_path, file_name_suffix=".jsonl", num_shards=1, shard_name_template=""
        )
        _ = (
            results.summary
            | "CollectSummaries" >> combiners.ToList()
            | "Finalise" >> beam.Map(finalise, context)
        )

    manifest = Path(output) / PROVIDER / "_runs" / context["run_id"] / "manifest.json"
    content = json.loads(manifest.read_text())["content"]
    print(json.dumps({"status": content["status"], "totals": content["totals"]}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
