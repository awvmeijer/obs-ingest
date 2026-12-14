"""Quality control: add flags, never remove or change a value.

Runs on the deduplicated table, which is sorted by station and time. The checks:

- range: the value is outside what is physically possible at the surface
- spike: the value jumps away from both neighbours by more than a threshold and comes back
- flatline: the same value repeats for a long run, which is what a stuck sensor looks like

The training layer decides later which flags to exclude. The thresholds are deliberately
loose: a flag should mean "almost certainly wrong", not "unusual weather".
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from obs_ingest import schema


@dataclass(frozen=True)
class Limits:
    low: float
    high: float
    spike: float | None = None  # step size that counts as a spike, None to skip the check
    flatline: int | None = None  # run length that counts as stuck, None to skip the check


LIMITS: dict[str, Limits] = {
    "temp_c": Limits(-90.0, 60.0, spike=8.0, flatline=24),
    "dewpoint_c": Limits(-100.0, 40.0, spike=10.0, flatline=24),
    "slp_hpa": Limits(850.0, 1090.0, spike=8.0, flatline=24),
    "wind_dir_deg": Limits(0.0, 360.0),
    "wind_speed_ms": Limits(0.0, 90.0),
    "visibility_m": Limits(0.0, 160000.0),
    "ceiling_m": Limits(0.0, 22000.0),
    "precip_mm": Limits(0.0, 500.0),
}

MAX_SPIKE_GAP_S = 2 * 3600  # neighbours further apart than this are not compared
MAX_FLATLINE_GAP_S = 3 * 3600  # a longer gap breaks a run


def range_mask(x: np.ndarray, limits: Limits) -> np.ndarray:
    with np.errstate(invalid="ignore"):
        return (x < limits.low) | (x > limits.high)


def spike_mask(
    x: np.ndarray, seconds: np.ndarray, station: np.ndarray, threshold: float
) -> np.ndarray:
    """True where a value jumps away from both neighbours and back."""
    n = len(x)
    out = np.zeros(n, dtype=bool)
    if n < 3:
        return out
    prev_ok = (station[1:-1] == station[:-2]) & (seconds[1:-1] - seconds[:-2] <= MAX_SPIKE_GAP_S)
    next_ok = (station[2:] == station[1:-1]) & (seconds[2:] - seconds[1:-1] <= MAX_SPIKE_GAP_S)
    with np.errstate(invalid="ignore"):
        d_prev = x[1:-1] - x[:-2]
        d_next = x[2:] - x[1:-1]
        jump = (np.abs(d_prev) > threshold) & (np.abs(d_next) > threshold)
        back = np.sign(d_prev) != np.sign(d_next)
    out[1:-1] = prev_ok & next_ok & jump & back
    return out


def flatline_mask(
    x: np.ndarray, seconds: np.ndarray, station: np.ndarray, run_length: int
) -> np.ndarray:
    """True for every value inside a run of `run_length` or more identical values."""
    n = len(x)
    if n == 0:
        return np.zeros(0, dtype=bool)
    valid = ~np.isnan(x)
    breaks = np.ones(n, dtype=bool)
    with np.errstate(invalid="ignore"):
        breaks[1:] = (
            (x[1:] != x[:-1])
            | (station[1:] != station[:-1])
            | (seconds[1:] - seconds[:-1] > MAX_FLATLINE_GAP_S)
            | ~valid[1:]
            | ~valid[:-1]
        )
    run = np.cumsum(breaks) - 1
    sizes = np.bincount(run)
    return (sizes[run] >= run_length) & valid


def _values(col: pa.ChunkedArray) -> np.ndarray:
    arr = col.combine_chunks()
    return pc.fill_null(arr, float("nan")).to_numpy(zero_copy_only=False).astype("float64")


def apply_qc(table: pa.Table) -> pa.Table:
    """Add range, spike and flatline bits to the flag columns.

    The table must be sorted by station and time, as `dedup_hourly` leaves it.
    """
    if table.num_rows == 0:
        return table
    seconds = pc.cast(table["time"].combine_chunks(), pa.int64()).to_numpy(zero_copy_only=False)
    _, station = np.unique(
        table["station_id"].combine_chunks().to_numpy(zero_copy_only=False).astype(str),
        return_inverse=True,
    )
    out = table
    for v in schema.VARIABLES:
        limits = LIMITS[v]
        x = _values(table[v])
        flag_name = schema.flag_column(v)
        flags = table[flag_name].combine_chunks().to_numpy(zero_copy_only=False).copy()
        flags[range_mask(x, limits)] |= schema.FLAG_OUT_OF_RANGE
        if limits.spike is not None:
            flags[spike_mask(x, seconds, station, limits.spike)] |= schema.FLAG_SPIKE
        if limits.flatline is not None:
            flags[flatline_mask(x, seconds, station, limits.flatline)] |= schema.FLAG_FLATLINE
        idx = out.schema.get_field_index(flag_name)
        out = out.set_column(idx, pa.field(flag_name, pa.uint8()), pa.array(flags, pa.uint8()))
    return out


def flag_counts(table: pa.Table) -> dict[str, dict[str, int]]:
    """Count rows per variable and flag, for the run summary."""
    counts: dict[str, dict[str, int]] = {}
    for v in schema.VARIABLES:
        flags = table[schema.flag_column(v)].combine_chunks().to_numpy(zero_copy_only=False)
        present = int(pc.sum(pc.is_valid(table[v])).as_py() or 0)
        per: dict[str, int] = {"present": present}
        for bit, name in schema.FLAG_NAMES.items():
            per[name] = int(np.count_nonzero(flags & bit))
        counts[v] = per
    return counts
