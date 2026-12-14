"""Adapter for NOAA Global Hourly (Integrated Surface Database) CSV files.

One file is one station for one year. The columns differ from file to file.
The mandatory fields pack a value and a quality code into one string, for example
TMP = "+0261,1" means 26.1 degrees Celsius with quality code 1.

Format reference: NOAA "Federal Climate Complex Data Documentation for Integrated
Surface Data (ISD)".
"""

from __future__ import annotations

import io

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv

from obs_ingest import schema
from obs_ingest.adapters.base import DeadLetter, ParseResult

NAME = "isd_global_hourly"

_COLUMNS = (
    "STATION",
    "DATE",
    "LATITUDE",
    "LONGITUDE",
    "ELEVATION",
    "REPORT_TYPE",
    "WND",
    "CIG",
    "VIS",
    "TMP",
    "DEW",
    "SLP",
    "AA1",
)

# Report types that are daily or monthly summaries, not observations.
_SUMMARY_TYPES = ("SOD", "SOM")

# Provider quality codes that mean suspect or erroneous.
_SUSPECT_CODES = ("2", "3", "6", "7")

_MAX_DEAD_TEXT = 500


def _extract(col: pa.ChunkedArray, pattern: str) -> tuple[pa.StructArray, np.ndarray]:
    """Regex-extract a packed field. Returns the struct and a 'malformed' mask.

    Malformed means the field is present but does not match the documented layout.
    """
    arr = col.combine_chunks() if isinstance(col, pa.ChunkedArray) else col
    out = pc.extract_regex(arr, pattern=pattern)
    present = pc.is_valid(arr).to_numpy(zero_copy_only=False)
    matched = pc.is_valid(out).to_numpy(zero_copy_only=False)
    return out, present & ~matched


def _number(struct: pa.StructArray, name: str, missing: int, scale: float) -> np.ndarray:
    """Pull one numeric part out of an extracted struct as float32, NaN when missing."""
    text = pc.utf8_ltrim(pc.struct_field(struct, name), characters="+")
    ints = pc.cast(text, pa.int32())
    values = ints.to_numpy(zero_copy_only=False).astype("float64")
    values[values == missing] = np.nan
    return (values / scale).astype("float32")


def _suspect(struct: pa.StructArray, name: str) -> np.ndarray:
    codes = pc.struct_field(struct, name)
    hit = pc.is_in(codes, value_set=pa.array(_SUSPECT_CODES))
    return pc.fill_null(hit, False).to_numpy(zero_copy_only=False)


def _flags(suspect: np.ndarray, malformed: np.ndarray, value: np.ndarray) -> np.ndarray:
    flags = np.zeros(len(value), dtype="uint8")
    flags[suspect & ~np.isnan(value)] |= schema.FLAG_PROVIDER_SUSPECT
    flags[malformed] |= schema.FLAG_MALFORMED
    return flags


def _float_column(col: pa.ChunkedArray) -> np.ndarray:
    """Plain numeric text column to float32. Unparseable text becomes NaN."""
    arr = col.combine_chunks()
    ok = pc.fill_null(pc.match_substring_regex(arr, r"^[+-]?\d+(\.\d+)?$"), False)
    clean = pc.if_else(ok, arr, pa.scalar(None, pa.string()))
    return pc.cast(clean, pa.float64()).to_numpy(zero_copy_only=False).astype("float32")


def parse(data: bytes, source_file: str) -> ParseResult:
    """Parse one Global Hourly CSV file into the shared schema."""
    dead: list[DeadLetter] = []

    def on_invalid_row(row: pacsv.InvalidRow) -> str:
        dead.append(
            DeadLetter(
                source_file=source_file,
                reason="bad_column_count",
                row_number=row.number - 1 if row.number is not None else None,
                text=row.text[:_MAX_DEAD_TEXT],
            )
        )
        return "skip"

    try:
        raw = pacsv.read_csv(
            io.BytesIO(data),
            read_options=pacsv.ReadOptions(block_size=1 << 24, use_threads=False),
            parse_options=pacsv.ParseOptions(invalid_row_handler=on_invalid_row),
            convert_options=pacsv.ConvertOptions(
                column_types={c: pa.string() for c in _COLUMNS},
                include_columns=list(_COLUMNS),
                include_missing_columns=True,
                strings_can_be_null=True,
                null_values=[""],
            ),
        )
    except (pa.ArrowInvalid, pa.ArrowKeyError) as exc:
        # The whole file is unreadable. The row count is unknown, so it is reported as zero
        # rows in and one dead letter for the file itself.
        return ParseResult(
            table=schema.parsed_schema().empty_table(),
            rows_in=1,
            dead=[DeadLetter(source_file, f"unreadable_file: {str(exc)[:200]}")],
        )

    rows_in = raw.num_rows + len(dead)
    n = raw.num_rows

    # Rows without a usable station ID or timestamp cannot be placed, so they are dead letters.
    station = raw["STATION"].combine_chunks()
    when = pc.strptime(
        raw["DATE"].combine_chunks(), format="%Y-%m-%dT%H:%M:%S", unit="s", error_is_null=True
    )
    has_station = pc.is_valid(station).to_numpy(zero_copy_only=False)
    has_time = pc.is_valid(when).to_numpy(zero_copy_only=False)
    placeable = has_station & has_time
    if not placeable.all():
        dates = raw["DATE"].combine_chunks().to_pylist()
        for i in np.flatnonzero(~placeable):
            reason = "missing_station" if not has_station[i] else "bad_date"
            dead.append(DeadLetter(source_file, reason, text=str(dates[i])[:_MAX_DEAD_TEXT]))

    report_type = pc.utf8_trim_whitespace(raw["REPORT_TYPE"].combine_chunks())
    is_summary = pc.fill_null(
        pc.is_in(report_type, value_set=pa.array(_SUMMARY_TYPES)), False
    ).to_numpy(zero_copy_only=False)
    is_summary &= placeable
    keep = placeable & ~is_summary

    tmp, tmp_bad = _extract(raw["TMP"], r"^(?P<v>[+-]\d{4}),(?P<q>.)$")
    dew, dew_bad = _extract(raw["DEW"], r"^(?P<v>[+-]\d{4}),(?P<q>.)$")
    slp, slp_bad = _extract(raw["SLP"], r"^(?P<v>\d{5}),(?P<q>.)$")
    wnd, wnd_bad = _extract(raw["WND"], r"^(?P<d>\d{3}),(?P<dq>.),(?P<t>.),(?P<s>\d{4}),(?P<sq>.)$")
    cig, cig_bad = _extract(raw["CIG"], r"^(?P<v>\d{5}),(?P<q>.),(?P<m>.),(?P<c>.)$")
    vis, vis_bad = _extract(raw["VIS"], r"^(?P<v>\d{6}),(?P<q>.),(?P<vc>.),(?P<vq>.)$")
    aa1, aa1_bad = _extract(raw["AA1"], r"^(?P<h>\d{2}),(?P<v>\d{4}),(?P<c>.),(?P<q>.)$")

    values: dict[str, np.ndarray] = {
        "temp_c": _number(tmp, "v", 9999, 10.0),
        "dewpoint_c": _number(dew, "v", 9999, 10.0),
        "slp_hpa": _number(slp, "v", 99999, 10.0),
        "wind_dir_deg": _number(wnd, "d", 999, 1.0),
        "wind_speed_ms": _number(wnd, "s", 9999, 10.0),
        "visibility_m": _number(vis, "v", 999999, 1.0),
        "ceiling_m": _number(cig, "v", 99999, 1.0),
        "precip_mm": _number(aa1, "v", 9999, 10.0),
    }
    flags: dict[str, np.ndarray] = {
        "temp_c": _flags(_suspect(tmp, "q"), tmp_bad, values["temp_c"]),
        "dewpoint_c": _flags(_suspect(dew, "q"), dew_bad, values["dewpoint_c"]),
        "slp_hpa": _flags(_suspect(slp, "q"), slp_bad, values["slp_hpa"]),
        "wind_dir_deg": _flags(_suspect(wnd, "dq"), wnd_bad, values["wind_dir_deg"]),
        "wind_speed_ms": _flags(_suspect(wnd, "sq"), wnd_bad, values["wind_speed_ms"]),
        "visibility_m": _flags(_suspect(vis, "q"), vis_bad, values["visibility_m"]),
        "ceiling_m": _flags(_suspect(cig, "q"), cig_bad, values["ceiling_m"]),
        "precip_mm": _flags(_suspect(aa1, "q"), aa1_bad, values["precip_mm"]),
    }
    hours = _number(aa1, "h", 99, 1.0)

    def nan_to_null(a: np.ndarray, typ: pa.DataType) -> pa.Array:
        return pa.array(a, type=typ, from_pandas=True)

    columns: dict[str, pa.Array] = {
        "station_id": station,
        "obs_time": pc.assume_timezone(when, "UTC"),
        "latitude": nan_to_null(_float_column(raw["LATITUDE"]), pa.float32()),
        "longitude": nan_to_null(_float_column(raw["LONGITUDE"]), pa.float32()),
        "elevation_m": nan_to_null(_float_column(raw["ELEVATION"]), pa.float32()),
        "report_type": report_type,
    }
    for v in schema.VARIABLES:
        columns[v] = nan_to_null(values[v], pa.float32())
        columns[schema.flag_column(v)] = pa.array(flags[v], type=pa.uint8())
    columns["precip_hours"] = pc.cast(nan_to_null(hours, pa.float32()), pa.int16())
    columns["source_file"] = pa.array([source_file] * n, type=pa.string())

    table = pa.table(columns, schema=schema.parsed_schema()).filter(pa.array(keep))
    result = ParseResult(
        table=table, rows_in=rows_in, summary_rows=int(is_summary.sum()), dead=dead
    )
    result.check()
    return result
