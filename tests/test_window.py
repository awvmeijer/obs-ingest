"""The training layer: fixed-length samples cut from one analysis partition."""

import datetime as dt

import numpy as np
import pyarrow as pa
import pytest

from obs_ingest import schema
from obs_ingest.transforms.window import (
    COVERAGE_LABELS,
    SPLITS,
    TRAIN_VARIABLES,
    WindowConfig,
    build_windows,
    finish_moments,
    split_of,
)

YEAR = 2023
START = dt.datetime(YEAR, 1, 1, tzinfo=dt.timezone.utc)


def _table(rows: list[tuple[str, int, float, int]]) -> pa.Table:
    """Rows are (station, hour of the year, temperature, temperature flag)."""
    out = schema.output_schema()
    n = len(rows)
    columns: dict[str, pa.Array] = {}
    for field in out:
        if field.name == "station_id":
            columns[field.name] = pa.array([r[0] for r in rows], type=field.type)
        elif field.name in ("time", "obs_time"):
            times = [START + dt.timedelta(hours=r[1]) for r in rows]
            columns[field.name] = pa.array(times, type=field.type)
        elif field.name == "temp_c":
            columns[field.name] = pa.array([r[2] for r in rows], type=field.type)
        elif field.name == schema.flag_column("temp_c"):
            columns[field.name] = pa.array([r[3] for r in rows], type=field.type)
        elif pa.types.is_string(field.type):
            columns[field.name] = pa.array(["x"] * n, type=field.type)
        elif pa.types.is_floating(field.type):
            columns[field.name] = pa.array([1.0] * n, type=field.type)
        else:
            columns[field.name] = pa.array([0] * n, type=field.type)
    return pa.table(columns, schema=out)


def _all(result) -> pa.Table:  # type: ignore[no-untyped-def]
    return pa.concat_tables([result.tables[s] for s in SPLITS])


def test_split_is_stable_and_roughly_80_10_10() -> None:
    names = [f"{i:011d}" for i in range(20_000)]
    counts = {s: 0 for s in SPLITS}
    for name in names:
        counts[split_of(name)] += 1
    assert split_of("72509014739") == split_of("72509014739")
    assert 0.78 < counts["train"] / len(names) < 0.82
    assert 0.08 < counts["validation"] / len(names) < 0.12
    assert 0.08 < counts["test"] / len(names) < 0.12


def test_full_station_year_gives_every_window() -> None:
    hours = 365 * 24
    table = _table([("A", h, float(h % 24), 0) for h in range(hours)])
    result = build_windows(table, YEAR, WindowConfig(hours=72, stride=72))
    samples = _all(result)
    assert result.windows_possible == hours // 72
    assert result.windows_kept == samples.num_rows == hours // 72
    first = samples.sort_by("start_time").slice(0, 1).to_pylist()[0]
    assert first["start_time"] == START
    assert first["temp_c"] == [float(h % 24) for h in range(72)]
    assert set(samples.schema.names) >= set(TRAIN_VARIABLES)


def test_gaps_and_flagged_values_become_nan_and_thin_windows_are_dropped() -> None:
    rows = [("A", h, 10.0, 0) for h in range(72)]
    rows[5] = ("A", 5, 99.0, schema.FLAG_SPIKE)  # excluded value
    del rows[40]  # missing hour
    # Second window: only half the hours are present, below the 0.9 coverage rule.
    rows += [("A", 72 + h, 10.0, 0) for h in range(36)]
    result = build_windows(_table(rows), YEAR, WindowConfig())
    samples = _all(result)
    assert result.windows_kept == samples.num_rows == 1
    temp = np.array(samples["temp_c"][0].as_py(), dtype="float64")
    assert np.isnan(temp[5]) and np.isnan(temp[40])
    # One window at 70 of 72 hours, one at 36 of 72, and the rest of the year empty.
    counts = dict(zip(COVERAGE_LABELS, result.coverage_counts, strict=True))
    assert counts["90-100"] == 1 and counts["50-60"] == 1
    assert counts["0"] == result.windows_possible - 2
    assert sum(result.coverage_counts) == result.windows_possible
    assert np.nansum(temp) == pytest.approx(700.0)


def test_station_never_in_two_splits_and_moments_use_train_only() -> None:
    stations = [f"S{i:03d}" for i in range(40)]
    rows = [(s, h, float(i), 0) for i, s in enumerate(stations) for h in range(72)]
    result = build_windows(_table(rows), YEAR, WindowConfig())
    seen: dict[str, str] = {}
    for split in SPLITS:
        for station in result.tables[split]["station_id"].to_pylist():
            assert seen.setdefault(station, split) == split
            assert split_of(station) == split
    assert len(seen) == 40
    train_values = [float(i) for i, s in enumerate(stations) if split_of(s) == "train"]
    stats = finish_moments(result.moments)["temp_c"]
    assert stats["count"] == 72 * len(train_values)
    assert stats["mean"] == pytest.approx(np.mean(train_values))
    assert stats["std"] == pytest.approx(np.std(train_values))


def test_rows_outside_the_year_are_ignored_and_empty_input_is_fine() -> None:
    rows = [("A", h, 1.0, 0) for h in range(-5, 72)]
    result = build_windows(_table(rows), YEAR, WindowConfig())
    assert result.windows_kept == 1
    empty = build_windows(schema.output_schema().empty_table(), YEAR, WindowConfig())
    assert empty.windows_kept == 0 and all(t.num_rows == 0 for t in empty.tables.values())
