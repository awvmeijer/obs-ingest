"""Cross-check of the hourly output against GHCN-Daily."""

import datetime as dt
import gzip
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from obs_ingest import crosscheck, schema
from obs_ingest.pipeline import main as ingest_main

GHCN = Path(__file__).parent / "fixtures" / "ghcn" / "2024.csv"


def test_ghcn_id_only_for_stations_with_a_wban_number() -> None:
    assert crosscheck.ghcn_id("72295023174") == "USW00023174"
    assert crosscheck.ghcn_id("01001099999") is None
    assert crosscheck.ghcn_id("short") is None


def test_daily_from_hourly_uses_the_local_day_and_skips_flagged_values() -> None:
    # Longitude -120 is eight hours behind UTC, so the local day starts at 08 UTC.
    start = dt.datetime(2024, 3, 1, 8, tzinfo=dt.timezone.utc)
    temps = [float(h) for h in range(24)] + [50.0, -5.0]
    flags = [0] * 24 + [schema.FLAG_SPIKE, 0]
    table = pa.table(
        {
            "station_id": ["72295023174"] * 26,
            "time": pa.array(
                [start + dt.timedelta(hours=h) for h in range(26)], pa.timestamp("ms", tz="UTC")
            ),
            "longitude": pa.array([-120.0] * 26, pa.float32()),
            "temp_c": pa.array(temps, pa.float32()),
            schema.flag_column("temp_c"): pa.array(flags, pa.uint8()),
        }
    )
    daily = crosscheck.daily_from_hourly(table).to_pylist()
    assert [(r["temp_c_max"], r["temp_c_min"], r["temp_c_count"]) for r in daily] == [
        (23.0, 0.0, 24),
        (-5.0, -5.0, 1),
    ]
    assert daily[0]["day"] == (dt.date(2024, 3, 1) - dt.date(1970, 1, 1)).days


def test_days_before_1970_are_rounded_down_not_towards_zero() -> None:
    # 1969-12-31 from 00 to 23 UTC at longitude 0 is one local day, the day before day 0.
    start = dt.datetime(1969, 12, 31, tzinfo=dt.timezone.utc)
    table = pa.table(
        {
            "station_id": ["72295023174"] * 24,
            "time": pa.array(
                [start + dt.timedelta(hours=h) for h in range(24)], pa.timestamp("ms", tz="UTC")
            ),
            "longitude": pa.array([0.0] * 24, pa.float32()),
            "temp_c": pa.array([float(h) for h in range(24)], pa.float32()),
            schema.flag_column("temp_c"): pa.array([0] * 24, pa.uint8()),
        }
    )
    daily = crosscheck.daily_from_hourly(table).to_pylist()
    assert [(r["day"], r["temp_c_count"]) for r in daily] == [(-1, 24)]


def _compare(hourly: list, daily: list) -> dict:  # type: ignore[type-arg]
    return next(crosscheck.compare((("S", "20240101"), {"hourly": hourly, "daily": daily})))[1]


def test_compare_classifies_station_days() -> None:
    both = [("TMAX", 20.0, True), ("TMIN", 10.0, True)]
    assert _compare([(19.4, 10.6, 24)], both) == {"status": "matched", "TMAX": -0.6, "TMIN": 0.6}
    assert _compare([(19.4, 10.6, 12)], both)["status"] == "too_few_hours"
    assert _compare([], both)["status"] == "daily_only"
    assert _compare([(19.4, 10.6, 24)], [])["status"] == "hourly_only"
    flagged = [("TMAX", 20.0, False)]
    assert _compare([(19.4, 10.6, 24)], flagged)["status"] == "daily_flagged_or_missing"
    half = _compare([(19.4, 10.6, 24)], [("TMAX", 20.0, False), ("TMIN", 10.0, True)])
    assert half == {"status": "matched", "TMIN": 0.6}


def test_station_stats_merge_like_one_pass() -> None:
    fn = crosscheck.StationStats()
    rows = [
        {"status": "matched", "TMAX": -0.5, "TMIN": 0.5},
        {"status": "matched", "TMAX": -2.0},
        {"status": "daily_only"},
    ]
    one = fn.create_accumulator()
    for row in rows:
        one = fn.add_input(one, row)
    parts = [fn.add_input(fn.create_accumulator(), row) for row in rows]
    assert fn.merge_accumulators(parts) == one
    assert one["status"] == {"matched": 2, "daily_only": 1}
    assert one["TMAX"] == [2, -2.5, 2.5, 1]


def test_percentile_from_histogram() -> None:
    hist = {-1.0: 5, 0.0: 90, 2.0: 5}
    assert crosscheck.percentile(hist, 0.05) == -1.0
    assert crosscheck.percentile(hist, 0.5) == 0.0
    assert crosscheck.percentile(hist, 0.99) == 2.0


@pytest.mark.parametrize("zipped", [False, True])
def test_end_to_end_on_fixtures(source_dir: Path, tmp_path: Path, zipped: bool) -> None:
    out = tmp_path / "out"
    args = [f"--source={source_dir}", "--years=2024", f"--output={out}", "--buckets=2"]
    assert ingest_main([*args, "--run_id=r1", "--window_hours=0"]) == 0
    ghcn = GHCN
    if zipped:
        ghcn = tmp_path / "2024.csv.gz"
        ghcn.write_bytes(gzip.compress(GHCN.read_bytes()))

    assert crosscheck.main([f"--output={out}", "--year=2024", f"--ghcn={ghcn}"]) == 0
    folder = out / "crosscheck" / "year=2024"
    summary = json.loads((folder / "summary.json").read_text())
    days = summary["station_days"]
    # Los Angeles is the only fixture station with a WBAN number.
    assert summary["stations_compared"] == 1
    assert days["matched"] >= 3
    tmax, tmin = summary["elements"]["TMAX"], summary["elements"]["TMIN"]
    assert tmax["days_compared"] == sum(tmax["histogram"].values()) == days["matched"]
    # Hourly reports can miss the peak, never exceed it by much.
    assert -1.5 <= tmax["mean_difference_c"] <= 0.2
    assert -0.2 <= tmin["mean_difference_c"] <= 1.5

    stations = pq.read_table(folder / "stations.parquet").to_pylist()
    assert [s["ghcn_id"] for s in stations] == ["USW00023174"]
    assert stations[0]["tmax_days"] == tmax["days_compared"]
