import math

from conftest import read_fixture

from obs_ingest import schema
from obs_ingest.adapters import isd_global_hourly as isd


def test_real_file_values_and_accounting() -> None:
    result = isd.parse(read_fixture("48698099999"), "2024/48698099999.csv")
    assert result.rows_in == 200
    assert result.table.num_rows + result.summary_rows + len(result.dead) == result.rows_in
    first = result.table.slice(0, 1).to_pylist()[0]
    # "+0261,1", "+0241,1", "10109,1", "340,1,N,0031,1" in the raw file
    assert first["station_id"] == "48698099999"
    assert math.isclose(first["temp_c"], 26.1, abs_tol=1e-4)
    assert math.isclose(first["dewpoint_c"], 24.1, abs_tol=1e-4)
    assert math.isclose(first["slp_hpa"], 1010.9, abs_tol=1e-3)
    assert first["wind_dir_deg"] == 340
    assert math.isclose(first["wind_speed_ms"], 3.1, abs_tol=1e-4)
    assert first["report_type"] == "FM-12"
    assert first["source_file"] == "2024/48698099999.csv"


def test_summary_rows_are_counted_not_kept() -> None:
    result = isd.parse(read_fixture("72295023174"), "2024/72295023174.csv")
    assert result.summary_rows > 0
    kept_types = set(result.table["report_type"].to_pylist())
    assert "SOD" not in kept_types and "SOM" not in kept_types


def test_crafted_faults() -> None:
    result = isd.parse(read_fixture("99999900001"), "2024/99999900001.csv")
    reasons = sorted(d.reason for d in result.dead)
    assert reasons == ["bad_column_count", "bad_date"]
    assert result.summary_rows == 1
    result.check()

    rows = {r["obs_time"].strftime("%d %H:%M"): r for r in result.table.to_pylist()}
    assert rows["01 05:00"]["temp_flag"] & schema.FLAG_PROVIDER_SUSPECT
    assert rows["01 05:00"]["temp_c"] is not None  # flagged, not removed
    assert rows["01 06:00"]["temp_c"] is None
    assert rows["01 06:00"]["temp_flag"] & schema.FLAG_MALFORMED
    assert rows["01 07:00"]["temp_c"] is None  # missing sentinel
    assert rows["01 07:00"]["temp_flag"] == 0


def test_unreadable_file_becomes_one_dead_letter() -> None:
    result = isd.parse(b"\x00\x01 not a csv", "2024/broken.csv")
    assert result.table.num_rows == 0
    assert len(result.dead) == 1
    assert result.dead[0].reason.startswith("unreadable_file")
    result.check()


def test_missing_optional_columns_are_null() -> None:
    data = b'"STATION","DATE","REPORT_TYPE","TMP"\n"1","2024-01-01T00:00:00","FM-12","+0100,1"\n'
    result = isd.parse(data, "2024/1.csv")
    row = result.table.to_pylist()[0]
    assert math.isclose(row["temp_c"], 10.0)
    assert row["slp_hpa"] is None and row["precip_mm"] is None
