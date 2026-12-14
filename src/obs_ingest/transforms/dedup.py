"""Deduplication: one report per station and hour.

Stations often send several reports for the same hour: a routine airport report (METAR),
a synoptic report (SYNOP), and special reports when the weather changes. A training set
on an hourly grid needs exactly one of them.

The rule, applied per station and per hour (report time rounded to the nearest hour):

1. Prefer the report with the most core variables present (temperature, dew point,
   sea level pressure, wind speed).
2. Then the report closest to the top of the hour.
3. Then by report type priority (see `TYPE_PRIORITY`).
4. Then by position in the source file, so the result is deterministic.

The winner is kept as it is. Values are not merged across reports, so every output row
traces back to exactly one input row.
"""

from __future__ import annotations

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from obs_ingest import schema

# Lower is better. Unknown types rank last.
TYPE_PRIORITY: dict[str, int] = {
    "FM-15": 0,  # METAR, routine aviation report
    "FM-12": 1,  # SYNOP, fixed land station
    "FM-13": 2,  # SHIP
    "FM-14": 3,  # SYNOP MOBIL
    "SAO": 4,  # older airways report
    "FM-16": 5,  # SPECI, special aviation report
    "SY-MT": 6,  # merged synoptic and METAR
}
_UNKNOWN_PRIORITY = 99


def _epoch_seconds(col: pa.ChunkedArray | pa.Array) -> np.ndarray:
    arr = col.combine_chunks() if isinstance(col, pa.ChunkedArray) else col
    return pc.cast(arr, pa.int64()).to_numpy(zero_copy_only=False)


def dedup_hourly(table: pa.Table) -> tuple[pa.Table, int]:
    """Keep one row per station and hour.

    Takes a table in `schema.parsed_schema()`. Returns the table in `schema.output_schema()`,
    sorted by station and time, and the number of rows merged away as duplicates.
    """
    n = table.num_rows
    if n == 0:
        return schema.output_schema().empty_table(), 0

    seconds = _epoch_seconds(table["obs_time"])
    hour = ((seconds + 1800) // 3600) * 3600
    offset = np.abs(seconds - hour)

    station_text = table["station_id"].combine_chunks()
    stations, station_code = np.unique(
        station_text.to_numpy(zero_copy_only=False).astype(str), return_inverse=True
    )
    del stations

    n_core = np.zeros(n, dtype="int8")
    for v in schema.CORE_VARIABLES:
        n_core += pc.is_valid(table[v]).to_numpy(zero_copy_only=False).astype("int8")

    types = table["report_type"].combine_chunks().to_numpy(zero_copy_only=False)
    priority = np.fromiter(
        (
            TYPE_PRIORITY.get(t, _UNKNOWN_PRIORITY) if t is not None else _UNKNOWN_PRIORITY
            for t in types
        ),
        dtype="int16",
        count=n,
    )

    position = np.arange(n)
    # lexsort sorts by the last key first.
    order = np.lexsort((position, priority, offset, -n_core, hour, station_code))
    s_station = station_code[order]
    s_hour = hour[order]
    first = np.ones(n, dtype=bool)
    first[1:] = (s_station[1:] != s_station[:-1]) | (s_hour[1:] != s_hour[:-1])

    group = np.cumsum(first) - 1
    group_size = np.bincount(group)

    # Exact duplicate timestamps inside a group: flag the winner so the fact is not lost.
    s_seconds = seconds[order]
    by_time = np.lexsort((s_seconds, group))
    g_sorted = group[by_time]
    t_sorted = s_seconds[by_time]
    same = (g_sorted[1:] == g_sorted[:-1]) & (t_sorted[1:] == t_sorted[:-1])
    has_exact_dup = np.zeros(len(group_size), dtype=bool)
    has_exact_dup[g_sorted[1:][same]] = True

    winners = order[first]
    kept = table.take(pa.array(winners))
    row_flags = np.where(has_exact_dup, schema.ROW_DUPLICATE_TIMESTAMP, 0).astype("uint8")

    columns: dict[str, pa.Array | pa.ChunkedArray] = {
        "station_id": kept["station_id"],
        "time": pa.array(s_hour[first], type=pa.timestamp("s", tz="UTC")),
        "obs_time": kept["obs_time"],
        "latitude": kept["latitude"],
        "longitude": kept["longitude"],
        "elevation_m": kept["elevation_m"],
        "report_type": kept["report_type"],
        "n_reports": pa.array(group_size.astype("int16"), type=pa.int16()),
        "row_flags": pa.array(row_flags, type=pa.uint8()),
    }
    for v in schema.VARIABLES:
        columns[v] = kept[v]
        columns[schema.flag_column(v)] = kept[schema.flag_column(v)]
    columns["precip_hours"] = kept["precip_hours"]
    columns["source_file"] = kept["source_file"]

    out = pa.table(columns, schema=schema.output_schema())
    return out, n - out.num_rows
