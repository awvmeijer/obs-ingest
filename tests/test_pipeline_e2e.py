"""End-to-end runs of the Beam pipeline on the fixture files, on the local runner."""

import hashlib
import json
import shutil
from pathlib import Path

import pyarrow.parquet as pq

from obs_ingest import schema
from obs_ingest.pipeline import main, parse_years


def _run(source: Path, out: Path, run_id: str, *extra: str) -> dict | None:
    args = [
        f"--source={source}",
        "--years=2024",
        f"--output={out}",
        "--buckets=2",
        f"--run_id={run_id}",
        *extra,
    ]
    assert main(args) == 0
    manifest = out / "_runs" / run_id / "manifest.json"
    return json.loads(manifest.read_text()) if manifest.exists() else None


def _checksums(out: Path) -> dict[str, str]:
    return {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted((out / "analysis" / "year=2024").glob("*.parquet"))
    }


def test_backfill_then_increment_then_rerun(source_dir: Path, tmp_path: Path) -> None:
    source = tmp_path / "source"
    shutil.copytree(source_dir, source)
    out = tmp_path / "out"

    # 1. Backfill.
    first = _run(source, out, "r1")
    assert first is not None
    totals = first["content"]["totals"]
    assert totals["files_in"] == 4
    assert totals["rows_in"] == (
        totals["rows_out"]
        + totals["rows_extra_reports"]
        + totals["rows_summary"]
        + totals["rows_dead"]
    )
    assert totals["rows_dead"] == 2
    dead = (out / "_runs" / "r1" / "dead_letter.jsonl").read_text().splitlines()
    assert sorted(json.loads(line)["reason"] for line in dead) == ["bad_column_count", "bad_date"]

    table = pq.read_table(out / "analysis")
    assert table.num_rows == totals["rows_out"]
    assert table.schema.remove_metadata().names[: len(schema.output_schema().names)] == (
        schema.output_schema().names
    )
    before = _checksums(out)

    # 2. Nothing changed: no work, no manifest.
    assert _run(source, out, "r2") is None

    # 3. One file gets a late report: only its partition is rebuilt.
    target = source / "2024" / "01001099999.csv"
    lines = target.read_text().splitlines(keepends=True)
    target.write_text("".join(lines) + lines[-1].replace("2024-01-0", "2024-02-0"))
    third = _run(source, out, "r3")
    assert third is not None
    assert third["content"]["totals"]["partitions"] == 1
    after = _checksums(out)
    changed = [name for name in before if before[name] != after[name]]
    assert len(changed) == 1

    # 4. Forced full rerun: byte-identical to what is already there.
    fourth = _run(source, out, "r4", "--force")
    assert fourth is not None
    assert _checksums(out) == after
    assert fourth["content"]["totals"]["partitions"] == 2


def test_removed_file_removes_its_rows(source_dir: Path, tmp_path: Path) -> None:
    source = tmp_path / "source"
    shutil.copytree(source_dir, source)
    out = tmp_path / "out"
    _run(source, out, "r1")
    rows_before = pq.read_table(out / "analysis").num_rows
    (source / "2024" / "99999900001.csv").unlink()
    _run(source, out, "r2")
    table = pq.read_table(out / "analysis")
    assert table.num_rows < rows_before
    assert "99999900001" not in set(table["station_id"].to_pylist())


def test_parse_years() -> None:
    assert parse_years("2024") == [2024]
    assert parse_years("2020-2022") == [2020, 2021, 2022]
    assert parse_years("1999, 2024,2001-2002") == [1999, 2001, 2002, 2024]


def test_training_layer_is_written_counted_and_can_be_switched_off(
    source_dir: Path, tmp_path: Path
) -> None:
    out = tmp_path / "out"
    manifest = _run(source_dir, out, "r1", "--window_hours=24")
    assert manifest is not None
    training = manifest["content"]["training"]
    assert training["window_hours"] == 24
    assert training["windows_kept"] == sum(training["samples"].values()) > 0

    samples = pq.read_table(out / "training")
    assert samples.num_rows == training["windows_kept"]
    assert all(len(v) == 24 for v in samples["temp_c"].to_pylist())
    # A station is in one split only.
    pairs = set(zip(samples["station_id"].to_pylist(), samples["split"].to_pylist(), strict=True))
    assert len(pairs) == len({station for station, _ in pairs})

    def sums() -> dict[str, str]:
        return {
            str(p.relative_to(out)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted((out / "training").rglob("*.parquet"))
        }

    before = sums()
    again = _run(source_dir, out, "r2", "--window_hours=24", "--force")
    assert again is not None and sums() == before
    assert again["content"]["training"]["moments"] == training["moments"]

    off = tmp_path / "off"
    plain = _run(source_dir, off, "r1", "--window_hours=0")
    assert plain is not None and plain["content"]["training"] is None
    assert not (off / "training").exists()
