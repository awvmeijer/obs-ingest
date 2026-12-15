"""The second provider: Singapore real-time readings, on a trimmed real sample."""

import datetime as dt
import json
import shutil
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest

from obs_ingest import schema
from obs_ingest.adapters import singapore_realtime as sg
from obs_ingest.singapore_daily import day_start, fingerprint, main

RAW = Path(__file__).parent / "fixtures" / "singapore"
DATE = "2026-12-13"
START = day_start(DATE)


def _pages(raw: Path = RAW) -> list[sg.Page]:
    files = sorted(raw.glob(f"*/{DATE}/page-*.json"))
    return [sg.parse_page(f.read_bytes(), str(f.relative_to(raw))) for f in files]


def _page(variable: str, readings: list, unit: str | None = None, code: int = 0) -> bytes:  # type: ignore[type-arg]
    body = {
        "code": code,
        "data": {
            "stations": [{"id": "S1", "location": {"latitude": 1.3, "longitude": 103.8}}],
            "readings": readings,
            "readingUnit": unit or sg.EXPECTED_UNITS[variable],
        },
    }
    return json.dumps(body).encode()


def test_day_start_is_midnight_singapore_time() -> None:
    assert dt.datetime.fromtimestamp(START, dt.timezone.utc).isoformat() == (
        "2026-12-12T16:00:00+00:00"
    )


def test_parse_page_keeps_or_dead_letters_every_reading() -> None:
    readings = [
        {"timestamp": "2026-12-13T10:00:00+08:00", "data": [{"stationId": "S1", "value": 28.5}]},
        {"timestamp": "2026-12-13T10:01:00+08:00", "data": [{"stationId": "S1", "value": None}]},
        {"timestamp": "not a time", "data": [{"stationId": "S1", "value": 28.0}]},
        {"timestamp": "2026-12-13T10:03:00+08:00", "data": [{"value": 28.0}]},
    ]
    page = sg.parse_page(
        _page("air-temperature", readings), f"air-temperature/{DATE}/page-000.json"
    )
    assert page.readings_in == 4 and page.values == [28.5]
    assert sorted(d.reason for d in page.dead) == ["bad_timestamp", "bad_value", "missing_station"]
    assert page.seconds == [START + 10 * 3600]


def test_a_changed_unit_or_a_broken_file_is_refused_not_converted() -> None:
    reading = [
        {"timestamp": "2026-12-13T10:00:00+08:00", "data": [{"stationId": "S1", "value": 5}]}
    ]
    path = f"wind-speed/{DATE}/page-000.json"
    wrong_unit = sg.parse_page(_page("wind-speed", reading, unit="km/h"), path)
    assert wrong_unit.values == [] and [d.reason for d in wrong_unit.dead] == ["unexpected_unit"]
    for data in (b"{not json", _page("wind-speed", reading, code=4)):
        broken = sg.parse_page(data, path)
        assert broken.readings_in == 1 and [d.reason for d in broken.dead] == ["unreadable_file"]


def test_dew_point_is_at_most_the_temperature() -> None:
    dew = sg.dew_point(np.array([30.0, 30.0, 30.0, np.nan]), np.array([100.0, 50.0, 0.0, 80.0]))
    assert dew[0] == pytest.approx(30.0, abs=0.01)
    assert dew[1] == pytest.approx(18.4, abs=0.2)
    assert np.isnan(dew[2]) and np.isnan(dew[3])


def test_combine_day_accounts_for_every_reading() -> None:
    pages = _pages()
    day = sg.combine_day(pages, f"singapore/{DATE}", START)
    assert day.readings_in == sum(p.readings_in for p in pages) > 0
    assert day.readings_in == (
        day.readings_used
        + day.readings_duplicate
        + day.readings_rain_incomplete
        + day.readings_next_day
        + len(day.dead)
    )
    # Two rain steps per station belong to an hour whose other ten steps are not in the sample.
    assert day.readings_rain_incomplete == 2 * 3
    # Readings from 23:30 on belong to the next day: 30 minutes of 4 variables and 12 rain steps.
    assert day.readings_next_day == 3 * (30 * 4 + 12)
    assert day.table.schema == schema.parsed_schema()


def test_values_units_and_hourly_rain() -> None:
    day = sg.combine_day(_pages(), f"singapore/{DATE}", START)
    rows = {(r["station_id"], r["obs_time"]): r for r in day.table.to_pylist()}
    at_23 = dt.datetime(2026, 12, 13, 15, 0, tzinfo=dt.timezone.utc)  # 23:00 in Singapore
    row = rows[("S109", at_23)]

    raw = {}
    for variable in ("air-temperature", "wind-speed", "rainfall"):
        for f in sorted((RAW / variable / DATE).glob("*.json")):
            for reading in json.loads(f.read_text())["data"]["readings"]:
                for item in reading["data"]:
                    if item["stationId"] == "S109":
                        raw[(variable, reading["timestamp"])] = item["value"]
    assert row["temp_c"] == pytest.approx(raw[("air-temperature", "2026-12-13T23:00:00+08:00")])
    knots = raw[("wind-speed", "2026-12-13T23:00:00+08:00")]
    assert row["wind_speed_ms"] == pytest.approx(knots * 0.514444, rel=1e-5)
    assert row["dewpoint_c"] <= row["temp_c"] and row["slp_hpa"] is None
    steps = [raw[("rainfall", f"2026-12-13T22:{m:02d}:00+08:00")] for m in range(0, 60, 5)]
    assert row["precip_mm"] == pytest.approx(sum(steps)) and row["precip_hours"] == 1
    # An hour with rain steps but no minute readings still gets a row.
    rain_only = rows[("S109", at_23 - dt.timedelta(hours=1))]
    assert rain_only["report_type"] == "SG-RAIN" and rain_only["temp_c"] is None


def test_first_hour_rain_comes_from_the_day_before() -> None:
    def rain(day: str, hour: int, value: float) -> list:  # type: ignore[type-arg]
        return [
            {
                "timestamp": f"{day}T{hour:02d}:{m:02d}:00+08:00",
                "data": [{"stationId": "S1", "value": value}],
            }
            for m in range(0, 60, 5)
        ]

    today = sg.parse_page(_page("rainfall", rain(DATE, 0, 0.5)), f"rainfall/{DATE}/page-000.json")
    before = sg.parse_page(
        _page("rainfall", rain("2026-12-12", 23, 0.2)), "rainfall/2026-12-12/page-000.json"
    )
    alone = sg.combine_day([today], "x", START)
    both = sg.combine_day([today], "x", START, [before])
    assert alone.table.num_rows == 1 and both.table.num_rows == 2
    totals = sorted(round(v, 3) for v in both.table["precip_mm"].to_pylist())
    assert totals == [2.4, 6.0]
    assert both.readings_in == alone.readings_in == both.readings_used == 12


def test_duplicate_readings_are_counted_and_the_first_is_kept() -> None:
    readings = [
        {"timestamp": "2026-12-13T10:00:00+08:00", "data": [{"stationId": "S1", "value": 28.5}]},
        {"timestamp": "2026-12-13T10:00:00+08:00", "data": [{"stationId": "S1", "value": 99.0}]},
    ]
    page = sg.parse_page(
        _page("air-temperature", readings), f"air-temperature/{DATE}/page-000.json"
    )
    day = sg.combine_day([page], "x", START)
    assert day.readings_duplicate == 1 and day.table["temp_c"].to_pylist() == [28.5]


def test_fingerprint_ignores_page_layout_but_not_values(tmp_path: Path) -> None:
    pages = _pages()
    merged = tmp_path / "raw"
    shutil.copytree(RAW, merged)
    folder = merged / "air-temperature" / DATE
    first, second = sorted(folder.glob("page-*.json"))[:2]
    a, b = json.loads(first.read_text()), json.loads(second.read_text())
    a["data"]["readings"] += b["data"]["readings"]
    first.write_text(json.dumps(a))
    second.unlink()
    assert fingerprint(_pages(merged), []) == fingerprint(pages, [])

    a["data"]["readings"][0]["data"][0]["value"] += 0.1
    first.write_text(json.dumps(a))
    assert fingerprint(_pages(merged), []) != fingerprint(pages, [])


def test_daily_pipeline_new_then_unchanged_then_rebuilt(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    shutil.copytree(RAW, raw)
    out = tmp_path / "out"

    def run(run_id: str) -> dict:  # type: ignore[type-arg]
        args = [f"--raw={raw}", f"--output={out}", f"--dates={DATE},2026-12-12"]
        assert main([*args, f"--run_id={run_id}"]) == 0
        path = out / "providers" / "singapore" / "_runs" / run_id / "manifest.json"
        return json.loads(path.read_text())["content"]

    first = run("r1")
    assert first["status"] == {"new": 1, "no_input": 1}
    totals = first["totals"]
    assert totals["rows_assembled"] == totals["rows_out"] + totals["rows_extra_reports"]
    data_file = out / "providers" / "singapore" / "analysis" / f"date={DATE}.parquet"
    table = pq.read_table(data_file)
    # Per station: the 23:00 hour from minute readings, and two earlier hours with rain only.
    assert table.num_rows == totals["rows_out"] == 9
    assert table.schema.names == schema.output_schema().names
    before = data_file.read_bytes()

    assert run("r2")["status"] == {"no_input": 1, "unchanged": 1}
    assert data_file.read_bytes() == before

    # A corrected reading arrives: the 23:00 temperature of one station changes.
    page = sorted((raw / "air-temperature" / DATE).glob("page-*.json"))[2]
    body = json.loads(page.read_text())
    for reading in body["data"]["readings"]:
        if reading["timestamp"] == "2026-12-13T23:00:00+08:00":
            reading["data"][0]["value"] = 20.0
    page.write_text(json.dumps(body))
    third = run("r3")
    assert third["status"] == {"no_input": 1, "rebuilt": 1}
    assert 20.0 in pq.read_table(data_file)["temp_c"].to_pylist()
