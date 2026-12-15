"""Training layer: cut each station's hourly series into fixed-length samples.

Input is one analysis partition (sorted by station and time, one row per station and hour).
Output is one row per sample: a station, a start time, and for each variable a fixed-length
list of hourly values. Missing hours and excluded values are NaN, so the NaN pattern is the
mask.

Rules:

- Windows are aligned to 00 UTC on the first day of the year and do not cross a year
  boundary. With the default length of 72 hours that leaves out at most the last three days
  of a station-year.
- A value is excluded (set to NaN) when it carries any of the `exclude_flags` bits.
- A window is kept only when at least `min_coverage` of its hours have a usable temperature.
- The split is decided by a hash of the station ID, so a station is never in two splits.
"""

from __future__ import annotations

import zlib
from dataclasses import dataclass

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from obs_ingest import schema

TRAIN_VARIABLES: tuple[str, ...] = (
    "temp_c",
    "dewpoint_c",
    "slp_hpa",
    "wind_speed_ms",
    "wind_dir_deg",
    "precip_mm",
)
SPLITS: tuple[str, ...] = ("train", "validation", "test")
DEFAULT_EXCLUDE = (
    schema.FLAG_PROVIDER_SUSPECT
    | schema.FLAG_OUT_OF_RANGE
    | schema.FLAG_SPIKE
    | schema.FLAG_FLATLINE
)


# Bins for the coverage breakdown: no usable hour at all, then steps of ten percent.
COVERAGE_EDGES = [0.0, 1e-9, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0 + 1e-9]
COVERAGE_LABELS = ("0", "0-10", "10-20", "20-30", "30-40", "40-50", "50-60", "60-70", "70-80",
                   "80-90", "90-100")  # fmt: skip


@dataclass(frozen=True)
class WindowConfig:
    hours: int = 72
    stride: int = 72
    min_coverage: float = 0.9
    exclude_flags: int = DEFAULT_EXCLUDE


def split_of(station_id: str) -> str:
    """80 percent train, 10 validation, 10 test, fixed by the station ID."""
    slot = zlib.crc32(("split:" + station_id).encode("utf-8")) % 10
    return "test" if slot == 0 else "validation" if slot == 1 else "train"


def training_schema(hours: int) -> pa.Schema:
    fields = [
        pa.field("station_id", pa.string()),
        pa.field("start_time", pa.timestamp("s", tz="UTC")),
        pa.field("latitude", pa.float32()),
        pa.field("longitude", pa.float32()),
        pa.field("elevation_m", pa.float32()),
    ]
    fields += [pa.field(v, pa.list_(pa.float32(), hours)) for v in TRAIN_VARIABLES]
    return pa.schema(fields)


@dataclass
class WindowResult:
    tables: dict[str, pa.Table]  # split -> samples
    windows_possible: int
    windows_kept: int
    # Per variable: count, sum and sum of squares over the train split, for normalisation.
    moments: dict[str, tuple[int, float, float]]
    # Possible windows by share of hours with a usable temperature. See COVERAGE_LABELS.
    coverage_counts: list[int]


def build_windows(table: pa.Table, year: int, config: WindowConfig) -> WindowResult:
    """Cut one analysis partition for one year into samples."""
    hours, stride = config.hours, config.stride
    out_schema = training_schema(hours)
    empty = {s: out_schema.empty_table() for s in SPLITS}
    moments = {v: (0, 0.0, 0.0) for v in TRAIN_VARIABLES}
    if table.num_rows == 0:
        return WindowResult(empty, 0, 0, moments, [0] * len(COVERAGE_LABELS))

    year_start = int(np.datetime64(f"{year}-01-01T00:00:00", "s").astype("int64"))
    year_end = int(np.datetime64(f"{year + 1}-01-01T00:00:00", "s").astype("int64"))
    n_hours = (year_end - year_start) // 3600
    starts = np.arange(0, n_hours - hours + 1, stride)

    whole_seconds = pc.cast(table["time"].combine_chunks(), pa.timestamp("s", tz="UTC"))
    seconds = pc.cast(whole_seconds, pa.int64()).to_numpy(zero_copy_only=False)
    hour_index = (seconds - year_start) // 3600
    in_year = (hour_index >= 0) & (hour_index < n_hours)

    station_ids = table["station_id"].combine_chunks().to_numpy(zero_copy_only=False).astype(str)
    names, first_row, codes = np.unique(station_ids, return_index=True, return_inverse=True)
    n_stations = len(names)

    def meta(column: str) -> np.ndarray:
        values = pc.fill_null(table[column].combine_chunks(), float("nan"))
        return values.to_numpy(zero_copy_only=False)[first_row].astype("float32")

    # One dense (station, hour) grid per variable, NaN where there is nothing usable.
    grids: dict[str, np.ndarray] = {}
    for v in TRAIN_VARIABLES:
        values = pc.fill_null(table[v].combine_chunks(), float("nan")).to_numpy(
            zero_copy_only=False
        )
        flags = table[schema.flag_column(v)].combine_chunks().to_numpy(zero_copy_only=False)
        usable = np.where((flags & config.exclude_flags) == 0, values, np.nan).astype("float32")
        grid = np.full((n_stations, n_hours), np.nan, dtype="float32")
        grid[codes[in_year], hour_index[in_year]] = usable[in_year]
        grids[v] = grid

    # windows[v] has shape (station, window, hour)
    index = starts[:, None] + np.arange(hours)[None, :]
    coverage = np.isfinite(grids["temp_c"][:, index]).mean(axis=2)
    keep = coverage >= config.min_coverage
    has_data = np.isfinite(grids["temp_c"]).any(axis=1)
    windows_possible = int(has_data.sum()) * len(starts)
    coverage_counts = np.histogram(coverage[has_data], bins=COVERAGE_EDGES)[0].tolist()

    st_idx, win_idx = np.nonzero(keep)
    splits = np.array([split_of(n) for n in names])
    lat, lon, elev = meta("latitude"), meta("longitude"), meta("elevation_m")
    start_seconds = year_start + starts * 3600

    tables: dict[str, pa.Table] = {}
    for split in SPLITS:
        chosen = splits[st_idx] == split
        s, w = st_idx[chosen], win_idx[chosen]
        columns: dict[str, pa.Array] = {
            "station_id": pa.array(names[s], type=pa.string()),
            "start_time": pa.array(start_seconds[w], type=pa.timestamp("s", tz="UTC")),
            "latitude": pa.array(lat[s], type=pa.float32(), from_pandas=True),
            "longitude": pa.array(lon[s], type=pa.float32(), from_pandas=True),
            "elevation_m": pa.array(elev[s], type=pa.float32(), from_pandas=True),
        }
        for v in TRAIN_VARIABLES:
            block = grids[v][s[:, None], index[w]] if len(s) else np.empty((0, hours), "float32")
            columns[v] = pa.FixedSizeListArray.from_arrays(
                pa.array(block.reshape(-1), type=pa.float32()), hours
            )
            if split == "train" and len(s):
                finite = block[np.isfinite(block)].astype("float64")
                moments[v] = (int(finite.size), float(finite.sum()), float((finite**2).sum()))
        tables[split] = pa.table(columns, schema=out_schema)

    return WindowResult(tables, windows_possible, int(keep.sum()), moments, coverage_counts)


def finish_moments(moments: dict[str, tuple[int, float, float]]) -> dict[str, dict[str, float]]:
    """Turn combined count, sum and sum of squares into mean and standard deviation."""
    stats: dict[str, dict[str, float]] = {}
    for v, (count, total, squares) in moments.items():
        if count == 0:
            stats[v] = {"count": 0, "mean": float("nan"), "std": float("nan")}
            continue
        mean = total / count
        variance = max(squares / count - mean * mean, 0.0)
        stats[v] = {"count": count, "mean": mean, "std": variance**0.5}
    return stats
