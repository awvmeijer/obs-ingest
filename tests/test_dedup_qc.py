import numpy as np
from conftest import read_fixture

from obs_ingest import schema
from obs_ingest.adapters import isd_global_hourly as isd
from obs_ingest.transforms.dedup import dedup_hourly
from obs_ingest.transforms.qc import (
    LIMITS,
    apply_qc,
    flag_counts,
    flatline_mask,
    range_mask,
    spike_mask,
)


def _crafted():
    parsed = isd.parse(read_fixture("99999900001"), "2024/99999900001.csv")
    out, extra = dedup_hourly(parsed.table)
    return parsed, apply_qc(out), extra


def test_one_row_per_station_hour_and_nothing_lost() -> None:
    parsed, out, extra = _crafted()
    assert out.num_rows + extra == parsed.table.num_rows
    keys = list(zip(out["station_id"].to_pylist(), out["time"].to_pylist(), strict=True))
    assert len(keys) == len(set(keys))
    assert keys == sorted(keys)


def test_winner_is_the_most_complete_report() -> None:
    _, out, _ = _crafted()
    rows = {r["time"].strftime("%d %H:%M"): r for r in out.to_pylist()}
    ten = rows["01 10:00"]
    assert ten["n_reports"] == 3
    assert ten["report_type"] == "FM-12"  # the METAR at the same minute had no pressure
    assert ten["slp_hpa"] is not None
    assert ten["row_flags"] & schema.ROW_DUPLICATE_TIMESTAMP


def test_dedup_is_deterministic_under_input_order() -> None:
    parsed = isd.parse(read_fixture("48698099999"), "2024/48698099999.csv")
    a, _ = dedup_hourly(parsed.table)
    rng = np.random.default_rng(0)
    shuffled = parsed.table.take(rng.permutation(parsed.table.num_rows))
    b, _ = dedup_hourly(shuffled)
    drop = ["n_reports"]  # same either way, kept in the comparison below
    assert (
        a.drop(drop)
        .select(["station_id", "time", "temp_c", "slp_hpa"])
        .equals(b.drop(drop).select(["station_id", "time", "temp_c", "slp_hpa"]))
    )
    assert a["n_reports"].equals(b["n_reports"])


def test_qc_flags_on_crafted_faults() -> None:
    _, out, _ = _crafted()
    rows = {r["time"].strftime("%d %H:%M"): r for r in out.to_pylist()}
    assert rows["01 01:00"]["temp_flag"] & schema.FLAG_SPIKE
    assert rows["01 03:00"]["temp_flag"] & schema.FLAG_OUT_OF_RANGE
    assert rows["01 03:00"]["temp_c"] is not None  # flagged, not removed
    assert rows["01 00:00"]["temp_flag"] == 0
    stuck = [r for k, r in rows.items() if k >= "02 00:00"]
    assert len(stuck) == 30
    assert all(r["dewpoint_flag"] & schema.FLAG_FLATLINE for r in stuck)
    assert not any(r["temp_flag"] & schema.FLAG_FLATLINE for r in stuck)
    counts = flag_counts(out)
    assert counts["dewpoint_c"]["flatline"] == 30


def test_masks_directly() -> None:
    sec = np.arange(6) * 3600
    station = np.zeros(6, dtype=int)
    x = np.array([10.0, 10.5, 25.0, 10.5, np.nan, 10.0])
    assert spike_mask(x, sec, station, 8.0).tolist() == [False, False, True, False, False, False]
    # A step change that stays is weather, not a spike.
    step = np.array([10.0, 10.0, 25.0, 25.0, 25.0, 25.0])
    assert not spike_mask(step, sec, station, 8.0).any()
    # A gap longer than two hours breaks the comparison.
    gap = sec.copy()
    gap[3:] += 5 * 3600
    assert not spike_mask(x, gap, station, 8.0).any()

    flat = np.array([1.0, 1.0, 1.0, 2.0, 2.0, np.nan])
    assert flatline_mask(flat, sec, station, 3).tolist() == [True, True, True, False, False, False]
    two_stations = np.array([0, 0, 1, 1, 1, 1])
    assert not flatline_mask(flat, sec, two_stations, 3).any()

    assert range_mask(np.array([-91.0, 0.0, 61.0, np.nan]), LIMITS["temp_c"]).tolist() == [
        True,
        False,
        True,
        False,
    ]
