"""The shared observation schema that every source adapter must produce.

One row is one report from one station at one time. Values are in SI-style units.
A missing value is null. A flagged value keeps its value and gets a bit in its flag column.
"""

from __future__ import annotations

import pyarrow as pa

# Variables that carry a value column and a flag column.
VARIABLES: tuple[str, ...] = (
    "temp_c",
    "dewpoint_c",
    "slp_hpa",
    "wind_dir_deg",
    "wind_speed_ms",
    "visibility_m",
    "ceiling_m",
    "precip_mm",
)

# Variables that decide which report wins when several exist for the same hour.
CORE_VARIABLES: tuple[str, ...] = ("temp_c", "dewpoint_c", "slp_hpa", "wind_speed_ms")

# Flag bits, per variable.
FLAG_PROVIDER_SUSPECT = 1  # the provider's own quality code says suspect or erroneous
FLAG_OUT_OF_RANGE = 2  # outside the physical range for the variable
FLAG_SPIKE = 4  # one-step jump up and back (or down and back)
FLAG_FLATLINE = 8  # identical value for a long run, a stuck sensor
FLAG_MALFORMED = 16  # field present but not parseable, value set to null

FLAG_NAMES: dict[int, str] = {
    FLAG_PROVIDER_SUSPECT: "provider_suspect",
    FLAG_OUT_OF_RANGE: "out_of_range",
    FLAG_SPIKE: "spike",
    FLAG_FLATLINE: "flatline",
    FLAG_MALFORMED: "malformed",
}

# Row flag bits.
ROW_DUPLICATE_TIMESTAMP = 1  # another report had exactly the same timestamp


def flag_column(variable: str) -> str:
    return variable.rsplit("_", 1)[0] + "_flag"


def parsed_schema() -> pa.Schema:
    """Schema straight out of an adapter, before dedup and quality control."""
    fields: list[pa.Field] = [
        pa.field("station_id", pa.string()),
        pa.field("obs_time", pa.timestamp("s", tz="UTC")),
        pa.field("latitude", pa.float32()),
        pa.field("longitude", pa.float32()),
        pa.field("elevation_m", pa.float32()),
        pa.field("report_type", pa.string()),
    ]
    for v in VARIABLES:
        fields.append(pa.field(v, pa.float32()))
        fields.append(pa.field(flag_column(v), pa.uint8()))
    fields.append(pa.field("precip_hours", pa.int16()))
    fields.append(pa.field("source_file", pa.string()))
    return pa.schema(fields)


def output_schema() -> pa.Schema:
    """Schema of the analysis layer: one row per station and hour."""
    fields: list[pa.Field] = [
        pa.field("station_id", pa.string()),
        pa.field("time", pa.timestamp("s", tz="UTC")),
        pa.field("obs_time", pa.timestamp("s", tz="UTC")),
        pa.field("latitude", pa.float32()),
        pa.field("longitude", pa.float32()),
        pa.field("elevation_m", pa.float32()),
        pa.field("report_type", pa.string()),
        pa.field("n_reports", pa.int16()),
        pa.field("row_flags", pa.uint8()),
    ]
    for v in VARIABLES:
        fields.append(pa.field(v, pa.float32()))
        fields.append(pa.field(flag_column(v), pa.uint8()))
    fields.append(pa.field("precip_hours", pa.int16()))
    fields.append(pa.field("source_file", pa.string()))
    return pa.schema(fields)
