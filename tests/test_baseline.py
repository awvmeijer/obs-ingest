"""The DuckDB baseline must agree with the Beam pipeline on what the kept rows are."""

import sys
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from obs_ingest.pipeline import main

duckdb = pytest.importorskip("duckdb")
sys.path.insert(0, str(Path(__file__).parent.parent / "baseline"))


def test_baseline_matches_pipeline(source_dir: Path, tmp_path: Path) -> None:
    import duckdb_baseline

    out = tmp_path / "out"
    assert main([f"--source={source_dir}", "--years=2024", f"--output={out}", "--buckets=2"]) == 0
    ours = pq.read_table(out / "analysis").sort_by(
        [("station_id", "ascending"), ("time", "ascending")]
    )

    con = duckdb.connect()
    target = tmp_path / "baseline.parquet"
    counts = duckdb_baseline.run_query(con, f"{source_dir}/*/*.csv", target)
    theirs = pq.read_table(target)

    assert counts["rows_out"] == ours.num_rows == theirs.num_rows
    assert ours["station_id"].to_pylist() == theirs["station_id"].to_pylist()
    for column in ("temp_c", "dewpoint_c", "slp_hpa", "wind_speed_ms", "precip_mm"):
        assert pc.sum(ours[column]).as_py() == pytest.approx(pc.sum(theirs[column]).as_py())
        assert ours[column].null_count == theirs[column].null_count
