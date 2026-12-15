"""Adapter for Singapore's real-time weather readings (data.gov.sg, National Environment Agency).

This provider is shaped very differently from the station files of the first adapter:

- One response page holds one variable for all stations, 25 timestamps at a time.
- Air temperature, relative humidity, wind speed and wind direction come once a minute.
  Rainfall comes as five-minute totals, from a larger set of stations.
- There is no dew point, pressure, visibility or cloud ceiling.

So a "report" in the shared schema has to be assembled first: one row per station and
minute, with the variables of that minute joined from several pages. The usual rule then
picks one row per station and hour. An hourly value is the reading nearest the hour, not
an average over the hour.

Conversions and derived values:

- Wind speed arrives in knots and is stored in metres per second.
- Dew point is derived from temperature and relative humidity of the same minute (Magnus
  formula). It is not a measurement.
- Precipitation is the sum of the twelve five-minute totals of the hour that ends at the
  row's hour. If any of the twelve is missing, the hour gets no precipitation value.
"""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass, field

import numpy as np
import pyarrow as pa

from obs_ingest import schema
from obs_ingest.adapters.base import DeadLetter

name = "singapore_realtime"

MINUTE_VARIABLES: dict[str, str] = {
    "air-temperature": "temp_c",
    "relative-humidity": "rh",
    "wind-speed": "wind_speed_ms",
    "wind-direction": "wind_dir_deg",
}
RAIN = "rainfall"
EXPECTED_UNITS: dict[str, str] = {
    "air-temperature": "deg C",
    "relative-humidity": "percentage",
    "wind-speed": "knots",
    "wind-direction": "degrees",
    "rainfall": "mm",
}
KNOT = 0.514444  # metres per second
RAIN_STEPS_PER_HOUR = 12


@dataclass
class Page:
    """One response page: readings of one variable."""

    variable: str
    stations: list[str] = field(default_factory=list)
    seconds: list[int] = field(default_factory=list)  # reading time, epoch seconds
    values: list[float] = field(default_factory=list)
    positions: dict[str, tuple[float, float]] = field(default_factory=dict)
    readings_in: int = 0
    dead: list[DeadLetter] = field(default_factory=list)


def variable_of(source_file: str) -> str:
    """The variable is the first folder of the path: <variable>/<date>/page-NNN.json."""
    return source_file.replace("\\", "/").split("/")[-3]


def parse_page(data: bytes, source_file: str) -> Page:
    """Parse one page. Every station value is one reading and is kept or dead-lettered."""
    page = Page(variable=variable_of(source_file))

    def dead(reason: str, text: str | None = None, row: int | None = None) -> None:
        page.dead.append(DeadLetter(source_file, reason, row, text[:300] if text else None))

    try:
        body = json.loads(data)
        payload = body["data"]
        readings = payload["readings"]
        if body.get("code") != 0:
            raise ValueError(f"code {body.get('code')}")
    except (ValueError, KeyError, TypeError) as exc:
        page.readings_in = 1
        dead("unreadable_file", str(exc))
        return page

    if payload.get("readingUnit") != EXPECTED_UNITS.get(page.variable):
        # A changed unit must never be converted with the old factor.
        n = sum(len(r.get("data", [])) for r in readings)
        page.readings_in = max(n, 1)
        for _ in range(page.readings_in):
            dead("unexpected_unit", str(payload.get("readingUnit")))
        return page

    for station in payload.get("stations", []):
        try:
            location = station["location"]
            page.positions[station["id"]] = (
                float(location["latitude"]),
                float(location["longitude"]),
            )
        except (KeyError, TypeError, ValueError):
            continue

    row = 0
    for reading in readings:
        try:
            when = dt.datetime.fromisoformat(reading["timestamp"])
            seconds = int(when.timestamp()) if when.tzinfo else None
        except (KeyError, TypeError, ValueError):
            seconds = None
        for item in reading.get("data", []):
            row += 1
            page.readings_in += 1
            station_id = item.get("stationId") if isinstance(item, dict) else None
            value = item.get("value") if isinstance(item, dict) else None
            if seconds is None:
                dead("bad_timestamp", json.dumps(reading.get("timestamp")), row)
            elif not isinstance(station_id, str) or not station_id:
                dead("missing_station", json.dumps(item), row)
            elif isinstance(value, bool) or not isinstance(value, (int, float)):
                dead("bad_value", json.dumps(item), row)
            else:
                page.stations.append(station_id)
                page.seconds.append(seconds)
                page.values.append(float(value))
    return page


def dew_point(temp_c: np.ndarray, rh: np.ndarray) -> np.ndarray:
    """Magnus formula. NaN where either input is missing or humidity is not above zero."""
    with np.errstate(invalid="ignore", divide="ignore"):
        ok = np.isfinite(temp_c) & np.isfinite(rh) & (rh > 0) & (rh <= 100)
        gamma = np.log(np.where(ok, rh, 1.0) / 100.0) + 17.625 * temp_c / (243.04 + temp_c)
        dew = 243.04 * gamma / (17.625 - gamma)
    return np.where(ok, dew, np.nan).astype("float32")


@dataclass
class DayResult:
    """One day assembled into the shared schema, with every reading accounted for."""

    table: pa.Table  # rows in `schema.parsed_schema()`, one per station and minute
    dead: list[DeadLetter]
    readings_in: int  # station values in all pages of the day
    readings_used: int  # values that ended up in a row of this day
    readings_duplicate: int  # same station, time and variable more than once
    readings_rain_incomplete: int  # five-minute totals of hours with a missing step
    readings_next_day: int  # values after 23:30 that belong to the next day's first hour

    def check(self) -> None:
        accounted = (
            self.readings_used
            + self.readings_duplicate
            + self.readings_rain_incomplete
            + self.readings_next_day
            + len(self.dead)
        )
        if accounted != self.readings_in:
            raise AssertionError(f"readings lost: in={self.readings_in} accounted={accounted}")


def _series(pages: list[Page], variable: str) -> tuple[np.ndarray, np.ndarray, np.ndarray, int]:
    chosen = [p for p in pages if p.variable == variable]
    stations = np.array([s for p in chosen for s in p.stations], dtype=object)
    seconds = np.array([t for p in chosen for t in p.seconds], dtype="int64")
    values = np.array([v for p in chosen for v in p.values], dtype="float64")
    return _first_per_key(stations, seconds, values)


def _first_per_key(
    stations: np.ndarray, seconds: np.ndarray, values: np.ndarray
) -> tuple[np.ndarray, np.ndarray, np.ndarray, int]:
    """Drop repeats of the same station and time, keeping the first. Returns the count dropped."""
    if len(stations) == 0:
        return stations, seconds, values, 0
    order = np.lexsort((np.arange(len(stations)), seconds, stations))
    s, t, v = stations[order], seconds[order], values[order]
    first = np.ones(len(s), dtype=bool)
    first[1:] = (s[1:] != s[:-1]) | (t[1:] != t[:-1])
    return s[first], t[first], v[first], int((~first).sum())


def combine_day(
    pages: list[Page],
    source_file: str,
    day_start: int,
    previous_pages: list[Page] | None = None,
) -> DayResult:
    """Join the pages of one day into one row per station and minute.

    The day owns the 24 hours from `day_start` (epoch seconds) on. A reading belongs to the
    hour it rounds to, so readings from 23:30 on belong to the next day's first hour and are
    left out here, with a count. The rain total of the day's first hour needs the last hour
    of the day before, which comes from `previous_pages` when they exist.
    """
    day_end = day_start + 86400
    readings_in = sum(p.readings_in for p in pages)
    dead = [d for p in pages for d in p.dead]
    positions: dict[str, tuple[float, float]] = {}
    for p in pages:
        positions.update(p.positions)

    duplicates = next_day = used = 0

    # Hourly rain: the hour ending at H holds the steps stamped H-60 min up to H-5 min.
    rain_s, rain_t, rain_v, dropped = _series(pages, RAIN)
    duplicates += dropped
    rain_hour = (rain_t // 3600 + 1) * 3600
    late = rain_hour >= day_end
    next_day += int(late.sum())
    own = len(rain_s) - int(late.sum())
    if previous_pages:
        prev_s, prev_t, prev_v, _ = _series(previous_pages, RAIN)
        carried = (prev_t // 3600 + 1) * 3600 == day_start
        rain_s = np.concatenate([prev_s[carried], rain_s[~late]])
        rain_hour = np.concatenate([np.full(int(carried.sum()), day_start), rain_hour[~late]])
        rain_v = np.concatenate([prev_v[carried], rain_v[~late]])
    else:
        rain_s, rain_hour, rain_v = rain_s[~late], rain_hour[~late], rain_v[~late]
    rain_total: dict[tuple[str, int], float] = {}
    rain_used = 0
    if len(rain_s):
        keys = np.array([f"{s}|{h}" for s, h in zip(rain_s, rain_hour, strict=True)])
        unique, inverse, counts = np.unique(keys, return_inverse=True, return_counts=True)
        sums = np.bincount(inverse, weights=rain_v)
        for key, count, total in zip(unique, counts, sums, strict=True):
            station, hour = key.rsplit("|", 1)
            if count == RAIN_STEPS_PER_HOUR:
                rain_total[(station, int(hour))] = float(total)
                # Steps carried over from the day before were counted in that day.
                rain_used += RAIN_STEPS_PER_HOUR if int(hour) != day_start else 0
    used += rain_used
    rain_incomplete = own - rain_used

    # One row per station and minute that has any minute variable.
    minute: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    index: dict[tuple[str, int], int] = {}
    for variable in MINUTE_VARIABLES:
        s, t, v, dropped = _series(pages, variable)
        duplicates += dropped
        late = (t + 1800) // 3600 * 3600 >= day_end
        next_day += int(late.sum())
        minute[variable] = (s[~late], t[~late], v[~late])
        for key in zip(s[~late].tolist(), t[~late].tolist(), strict=True):
            index.setdefault(key, len(index))
    # Rain-only rows, for station-hours where no minute row will round to that hour.
    hours_with_rows = {(s, (t + 1800) // 3600 * 3600) for s, t in index}
    for key in sorted(rain_total):
        if key not in hours_with_rows:
            index.setdefault(key, len(index))

    n = len(index)
    row_station = np.array([k[0] for k in index], dtype=object)
    row_seconds = np.array([k[1] for k in index], dtype="int64")
    columns = {v: np.full(n, np.nan, dtype="float64") for v in MINUTE_VARIABLES.values()}
    for variable, column in MINUTE_VARIABLES.items():
        s, t, v = minute[variable]
        rows = np.array([index[k] for k in zip(s.tolist(), t.tolist(), strict=True)], dtype="int64")
        columns[column][rows] = v
        used += len(v)

    precip = np.full(n, np.nan, dtype="float64")
    row_hour = (row_seconds + 1800) // 3600 * 3600
    for i, key in enumerate(zip(row_station.tolist(), row_hour.tolist(), strict=True)):
        hour_total = rain_total.get(key)
        if hour_total is not None:
            precip[i] = hour_total

    def col(values: np.ndarray) -> pa.Array:
        return pa.array(values.astype("float32"), type=pa.float32(), from_pandas=True)

    nulls = pa.nulls(n, pa.float32())
    zeros = pa.array(np.zeros(n, dtype="uint8"))
    has_minute = np.zeros(n, dtype=bool)
    for values in columns.values():
        has_minute |= np.isfinite(values)
    has_rain = np.isfinite(precip)
    data: dict[str, pa.Array] = {
        "station_id": pa.array(row_station.tolist(), pa.string()),
        "obs_time": pa.array(row_seconds, pa.timestamp("s", tz="UTC")),
        "latitude": col(np.array([positions.get(s, (np.nan, np.nan))[0] for s in row_station])),
        "longitude": col(np.array([positions.get(s, (np.nan, np.nan))[1] for s in row_station])),
        "elevation_m": nulls,
        "report_type": pa.array(np.where(has_minute, "SG-1MIN", "SG-RAIN").tolist(), pa.string()),
        "temp_c": col(columns["temp_c"]),
        "dewpoint_c": col(dew_point(columns["temp_c"], columns["rh"])),
        "slp_hpa": nulls,
        "wind_dir_deg": col(columns["wind_dir_deg"]),
        "wind_speed_ms": col(columns["wind_speed_ms"] * KNOT),
        "visibility_m": nulls,
        "ceiling_m": nulls,
        "precip_mm": col(precip),
        "precip_hours": pa.array(np.where(has_rain, 1, 0).astype("int16"), mask=~has_rain),
        "source_file": pa.array([source_file] * n, pa.string()),
    }
    for name_ in schema.VARIABLES:
        data[schema.flag_column(name_)] = zeros
    out = schema.parsed_schema()
    table = pa.table({f.name: data[f.name] for f in out}, schema=out)
    # Fixed order, so the same pages always give the same table.
    table = table.sort_by([("station_id", "ascending"), ("obs_time", "ascending")])

    result = DayResult(
        table=table,
        dead=dead,
        readings_in=readings_in,
        readings_used=used,
        readings_duplicate=duplicates,
        readings_rain_incomplete=rain_incomplete,
        readings_next_day=next_day,
    )
    result.check()
    return result
