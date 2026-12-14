"""Cross-check against a second provider: daily maximum and minimum temperature.

The hourly output of the main pipeline is compared with GHCN-Daily, a separate NOAA product
with its own processing and quality control. For United States stations the two share the
five-digit WBAN number, which gives a join key without a lookup table.

Shape of the graph:

    analysis partitions -> DailyFromHourly  \
                                             CoGroupByKey on (station, day) -> Compare
    GHCN-Daily year file -> ReadGhcnDaily   /                                    |
                                                    per-station statistics  <----+
                                                    histogram of differences <---+

Unlike the main pipeline, this one shuffles data rows: about two million station-days per
year go through the join.

What agreement to expect. GHCN-Daily takes the maximum and minimum from the station's
continuous record. An hourly report can miss the peak between two reports, so the hourly
maximum should be equal or slightly lower, and the hourly minimum equal or slightly higher.
A large or one-sided difference points at a problem here: a wrong unit, a wrong day
boundary, or a dedup rule that keeps the wrong report.
"""

from __future__ import annotations

import argparse
import gzip
import io
import json
import logging
import sys
import urllib.request
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import apache_beam as beam
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from apache_beam.options.pipeline_options import PipelineOptions, PortableOptions
from apache_beam.transforms import combiners

from obs_ingest import schema
from obs_ingest.retry import with_retries
from obs_ingest.transforms.window import DEFAULT_EXCLUDE

log = logging.getLogger("obs_ingest.crosscheck")

GHCN_URL = "https://noaa-ghcn-pds.s3.amazonaws.com/csv.gz/by_year/{year}.csv.gz"
GHCN_COLUMNS = ("id", "date", "element", "value", "m_flag", "q_flag", "s_flag", "obs_time")
ELEMENTS = ("TMAX", "TMIN")
MIN_HOURS = 22  # a day needs this many usable hourly temperatures to be compared
BIN = 0.5  # width of a histogram bin, degrees Celsius
CLIP = 10.0  # differences beyond this go into the outermost bins

Key = tuple[str, str]  # GHCN station ID, day as YYYYMMDD


def ghcn_id(station_id: str) -> str | None:
    """The GHCN-Daily ID of a United States station, from the WBAN part of the hourly ID."""
    wban = station_id[6:11]
    if len(station_id) != 11 or wban == "99999" or not wban.isdigit():
        return None
    return "USW000" + wban


def daily_from_hourly(table: pa.Table) -> pa.Table:
    """One row per station and local day: max, min and number of usable hourly temperatures.

    The day runs from midnight to midnight in local standard time, taken as the whole-hour
    offset nearest to the station's longitude. That is the day GHCN-Daily uses for these
    stations, up to stations whose legal time zone differs from their longitude.
    """
    flags = table[schema.flag_column("temp_c")]
    usable = pc.and_(
        pc.is_valid(table["temp_c"]), pc.equal(pc.bit_wise_and(flags, DEFAULT_EXCLUDE), 0)
    )
    usable = pc.and_(usable, pc.is_valid(table["longitude"]))
    t = table.filter(usable).select(["station_id", "time", "longitude", "temp_c"])
    seconds = pc.cast(pc.cast(t["time"], pa.timestamp("s", tz="UTC")), pa.int64())
    offset = pc.multiply(pc.cast(pc.round(pc.divide(t["longitude"], 15.0)), pa.int64()), 3600)
    # Days since 1970, rounded down. Arrow's integer division rounds towards zero, which
    # puts every moment before 1970 on the wrong day, so the division is done in numpy.
    local = pc.add(seconds, offset).combine_chunks().to_numpy(zero_copy_only=False)
    day = pa.array(np.floor_divide(local, 86400), pa.int64())
    daily = (
        t.append_column("day", day)
        .group_by(["station_id", "day"])
        .aggregate([("temp_c", "max"), ("temp_c", "min"), ("temp_c", "count")])
    )
    return daily.sort_by([("station_id", "ascending"), ("day", "ascending")])


class DailyFromHourly(beam.DoFn):
    def process(self, path: str) -> Iterator[tuple[Key, tuple[float, float, int]]]:
        columns = ["station_id", "time", "longitude", "temp_c", schema.flag_column("temp_c")]
        daily = daily_from_hourly(pq.read_table(path, columns=columns))
        days = (daily["day"].to_numpy() * 86400).astype("datetime64[s]").astype("datetime64[D]")
        labels = np.char.replace(days.astype(str), "-", "")
        stations = daily["station_id"].to_pylist()
        tmax = daily["temp_c_max"].to_pylist()
        tmin = daily["temp_c_min"].to_pylist()
        count = daily["temp_c_count"].to_pylist()
        for i, station in enumerate(stations):
            other = ghcn_id(station)
            if other is not None:
                yield (other, str(labels[i])), (float(tmax[i]), float(tmin[i]), int(count[i]))


def open_ghcn(location: str) -> io.BufferedIOBase:
    """Open the year file. Remote files are fetched whole first, with retries."""
    if "://" not in location:
        raw: io.BufferedIOBase = open(location, "rb")  # noqa: SIM115 - closed by the caller
    else:

        def fetch() -> bytes:
            with urllib.request.urlopen(location, timeout=600) as resp:
                body: bytes = resp.read()
            return body

        raw = io.BytesIO(with_retries(fetch))
    return gzip.GzipFile(fileobj=raw) if location.endswith(".gz") else raw


def ghcn_batches(stream: io.BufferedIOBase) -> Iterator[pa.Table]:
    """Daily maximum and minimum temperature rows of United States WBAN stations."""
    reader = pacsv.open_csv(
        stream,
        read_options=pacsv.ReadOptions(column_names=list(GHCN_COLUMNS), block_size=32 << 20),
        convert_options=pacsv.ConvertOptions(
            column_types={name: pa.string() for name in GHCN_COLUMNS},
            include_columns=["id", "date", "element", "value", "q_flag"],
            strings_can_be_null=True,
        ),
    )
    wanted = pa.array(ELEMENTS)
    for batch in reader:
        keep = pc.and_(pc.starts_with(batch["id"], "USW"), pc.is_in(batch["element"], wanted))
        if pc.sum(keep).as_py():
            yield pa.Table.from_batches([batch.filter(keep)])


class ReadGhcnDaily(beam.DoFn):
    def process(self, location: str) -> Iterator[tuple[Key, tuple[str, float, bool]]]:
        with open_ghcn(location) as stream:
            for table in ghcn_batches(stream):
                # Values are tenths of a degree Celsius.
                rows = zip(
                    table["id"].to_pylist(),
                    table["date"].to_pylist(),
                    table["element"].to_pylist(),
                    table["value"].to_pylist(),
                    table["q_flag"].to_pylist(),
                    strict=True,
                )
                for station, date, element, value, q_flag in rows:
                    yield (station, date), (element, int(value) / 10.0, q_flag is None)


def compare(
    element: tuple[Key, dict[str, Iterable[Any]]],
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Classify one station-day and, when both sides are usable, emit the differences."""
    (station, _day), sides = element
    hourly = list(sides["hourly"])
    daily = {name: (value, ok) for name, value, ok in sides["daily"]}
    out: dict[str, Any] = {"status": "matched"}
    if not hourly:
        out["status"] = "daily_only"
    elif not daily:
        out["status"] = "hourly_only"
    elif hourly[0][2] < MIN_HOURS:
        out["status"] = "too_few_hours"
    else:
        tmax, tmin, _count = hourly[0]
        for name, ours in (("TMAX", tmax), ("TMIN", tmin)):
            if name in daily and daily[name][1]:
                out[name] = round(ours - daily[name][0], 1)
        if "TMAX" not in out and "TMIN" not in out:
            out["status"] = "daily_flagged_or_missing"
    yield station, out


class StationStats(beam.CombineFn):
    """Per station: day counts by status, and for each element the size of the differences."""

    def create_accumulator(self) -> dict[str, Any]:
        return {"status": {}, "TMAX": [0, 0.0, 0.0, 0], "TMIN": [0, 0.0, 0.0, 0]}

    def add_input(self, acc: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
        acc["status"][row["status"]] = acc["status"].get(row["status"], 0) + 1
        for name in ELEMENTS:
            if name in row:
                d = row[name]
                a = acc[name]
                a[0] += 1
                a[1] += d
                a[2] += abs(d)
                a[3] += abs(d) <= 1.0
        return acc

    def merge_accumulators(self, accs: Iterable[dict[str, Any]]) -> dict[str, Any]:
        merged = self.create_accumulator()
        for acc in accs:
            for status, n in acc["status"].items():
                merged["status"][status] = merged["status"].get(status, 0) + n
            for name in ELEMENTS:
                for i in range(4):
                    merged[name][i] += acc[name][i]
        return merged

    def extract_output(self, acc: dict[str, Any]) -> dict[str, Any]:
        return acc


def bins(row: tuple[str, dict[str, Any]]) -> Iterator[tuple[str, float]]:
    for name in ELEMENTS:
        if name in row[1]:
            clipped = max(-CLIP, min(CLIP, row[1][name]))
            yield name, round(round(clipped / BIN) * BIN, 1)


def percentile(histogram: dict[float, int], q: float) -> float:
    total = sum(histogram.values())
    seen = 0
    for value in sorted(histogram):
        seen += histogram[value]
        if seen >= q * total:
            return value
    return float("nan")


def summarise(
    stations: list[tuple[str, dict[str, Any]]],
    histogram: list[tuple[tuple[str, float], int]],
    context: dict[str, Any],
) -> dict[str, Any]:
    stations = sorted(stations)
    status: dict[str, int] = {}
    totals = {name: [0, 0.0, 0.0, 0] for name in ELEMENTS}
    for _station, acc in stations:
        for key, n in acc["status"].items():
            status[key] = status.get(key, 0) + n
        for name in ELEMENTS:
            for i in range(4):
                totals[name][i] += acc[name][i]

    elements: dict[str, Any] = {}
    for name in ELEMENTS:
        n, total, absolute, within = totals[name]
        hist = {value: count for (element, value), count in histogram if element == name}
        elements[name] = {
            "days_compared": n,
            "mean_difference_c": total / n if n else None,
            "mean_absolute_difference_c": absolute / n if n else None,
            "share_within_1c": within / n if n else None,
            "p05_c": percentile(hist, 0.05) if n else None,
            "median_c": percentile(hist, 0.5) if n else None,
            "p95_c": percentile(hist, 0.95) if n else None,
            "histogram": {f"{value:+.1f}": hist[value] for value in sorted(hist)},
        }

    with_match = [s for s, acc in stations if acc["TMAX"][0] or acc["TMIN"][0]]
    summary = {
        "year": context["year"],
        "ghcn_source": context["ghcn"],
        "difference": "hourly pipeline minus GHCN-Daily, degrees Celsius",
        "min_hours_per_day": MIN_HOURS,
        "histogram_bin_c": BIN,
        "stations_seen": len(stations),
        "stations_compared": len(with_match),
        "station_days": dict(sorted(status.items())),
        "elements": elements,
    }

    out = Path(context["output"]) / "crosscheck" / f"year={context['year']}"
    out.mkdir(parents=True, exist_ok=True)
    rows = [
        {
            "ghcn_id": station,
            "days_matched": acc["status"].get("matched", 0),
            **{
                f"{name.lower()}_{field}": value
                for name in ELEMENTS
                for field, value in (
                    ("days", acc[name][0]),
                    ("mean_difference_c", acc[name][1] / acc[name][0] if acc[name][0] else None),
                    (
                        "mean_abs_difference_c",
                        acc[name][2] / acc[name][0] if acc[name][0] else None,
                    ),
                    ("share_within_1c", acc[name][3] / acc[name][0] if acc[name][0] else None),
                )
            },
        }
        for station, acc in stations
        if station in set(with_match)
    ]
    if rows:
        pq.write_table(pa.Table.from_pylist(rows), out / "stations.parquet", compression="zstd")
    (out / "summary.json").write_text(json.dumps(summary, indent=1, sort_keys=True))
    return summary


def build_graph(p: beam.Pipeline, partitions: list[str], context: dict[str, Any]) -> None:
    hourly = (
        p
        | "Partitions" >> beam.Create(partitions)
        | "SpreadPartitions" >> beam.Reshuffle()
        | "DailyFromHourly" >> beam.ParDo(DailyFromHourly())
    )
    daily = (
        p
        | "GhcnFile" >> beam.Create([context["ghcn"]])
        | "ReadGhcnDaily" >> beam.ParDo(ReadGhcnDaily())
    )
    compared = (
        {"hourly": hourly, "daily": daily}
        | "JoinOnStationDay" >> beam.CoGroupByKey()
        | "Compare" >> beam.FlatMap(compare)
    )
    stations = (
        compared
        | "PerStation" >> beam.CombinePerKey(StationStats())
        | "StationList" >> combiners.ToList()
    )
    histogram = (
        compared
        | "Bins" >> beam.FlatMap(bins)
        | "CountBins" >> combiners.Count.PerElement()
        | "BinList" >> combiners.ToList()
    )
    _ = stations | "Summarise" >> beam.Map(
        summarise, histogram=beam.pvalue.AsSingleton(histogram), context=context
    )


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--output", required=True, help="Output root of the main pipeline (local)")
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--ghcn", default=None, help="GHCN-Daily year file, path or URL")
    args, beam_args = ap.parse_known_args(argv)

    root = Path(args.output).resolve()
    partitions = sorted(str(p) for p in (root / "analysis" / f"year={args.year}").glob("*.parquet"))
    if not partitions:
        log.error("no analysis partitions for %d under %s", args.year, root)
        return 1
    context = {
        "output": str(root),
        "year": args.year,
        "ghcn": args.ghcn or GHCN_URL.format(year=args.year),
    }
    options = PipelineOptions(beam_args)
    portable = options.view_as(PortableOptions)
    if portable.job_server_timeout == 300:
        portable.job_server_timeout = 24 * 3600
    with beam.Pipeline(options=options) as p:
        build_graph(p, partitions, context)

    summary = json.loads((root / "crosscheck" / f"year={args.year}" / "summary.json").read_text())
    summary["elements"] = {
        name: {k: v for k, v in e.items() if k != "histogram"}
        for name, e in summary["elements"].items()
    }
    print(json.dumps(summary, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
