"""Single-machine baseline: the same job in DuckDB, without Beam.

Purpose: an honest answer to "did this need a pipeline framework at all?". It does the bulk
of the work the Beam pipeline does for one year: read every station file, unpack the packed
fields, keep one report per station and hour by the same rule, add the provider and range
flags, and write Parquet. It does not do spike or stuck-sensor checks, dead letters, pinned
inputs, increments or a manifest.

Files are downloaded to local disk first (on threads), then queried. Both phases are timed.

    python baseline/duckdb_baseline.py --years 2024 --work /mnt/baseline --limit_files 0
"""

from __future__ import annotations

import argparse
import json
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

from obs_ingest import inventory
from obs_ingest.pipeline import parse_years
from obs_ingest.retry import with_retries
from obs_ingest.transforms.dedup import TYPE_PRIORITY
from obs_ingest.transforms.qc import LIMITS

SOURCE = "https://noaa-global-hourly-pds.s3.amazonaws.com"
WANTED = ("STATION", "DATE", "REPORT_TYPE", "LATITUDE", "LONGITUDE", "ELEVATION",
          "WND", "CIG", "VIS", "TMP", "DEW", "SLP", "AA1")  # fmt: skip


def download(files: list[inventory.SourceFile], dest: Path, threads: int) -> int:
    def one(f: inventory.SourceFile) -> int:
        target = dest / f.key
        target.parent.mkdir(parents=True, exist_ok=True)

        def fetch() -> bytes:
            with urllib.request.urlopen(f"{SOURCE}/{f.key}", timeout=300) as resp:
                return bytes(resp.read())

        data = with_retries(fetch)
        target.write_bytes(data)
        return len(data)

    with ThreadPoolExecutor(max_workers=threads) as pool:
        return sum(pool.map(one, files))


def value(field: str, part: int, missing: str, scale: float) -> str:
    raw = f"split_part({field}, ',', {part})"
    return f"try_cast(nullif(ltrim({raw}, '+'), '{missing}') AS INTEGER) / {scale}"


def suspect(field: str, part: int) -> str:
    return f"(split_part({field}, ',', {part}) IN ('2','3','6','7'))::UTINYINT"


def out_of_range(column: str, name: str) -> str:
    lim = LIMITS[name]
    return f"(coalesce({column} < {lim.low} OR {column} > {lim.high}, false))::UTINYINT * 2"


def run_query(con: duckdb.DuckDBPyConnection, glob: str, out: Path) -> dict[str, int]:
    con.execute(
        f"""
        CREATE OR REPLACE VIEW raw AS
        SELECT * FROM read_csv('{glob}', union_by_name = true, all_varchar = true,
                               filename = true, header = true, quote = '"',
                               ignore_errors = true)
        """
    )
    present = {row[0] for row in con.execute("DESCRIBE raw").fetchall()}
    cols = ", ".join(c if c in present else f"NULL::VARCHAR AS {c}" for c in WANTED)
    priority = " ".join(f"WHEN '{k}' THEN {v}" for k, v in TYPE_PRIORITY.items())
    con.execute(
        f"""
        CREATE OR REPLACE TABLE parsed AS
        WITH src AS (SELECT {cols}, filename FROM raw)
        SELECT
          STATION AS station_id,
          try_strptime(DATE, '%Y-%m-%dT%H:%M:%S') AS obs_time,
          trim(REPORT_TYPE) AS report_type,
          try_cast(LATITUDE AS FLOAT) AS latitude,
          try_cast(LONGITUDE AS FLOAT) AS longitude,
          try_cast(ELEVATION AS FLOAT) AS elevation_m,
          ({value("TMP", 1, "9999", 10.0)})::FLOAT AS temp_c,
          ({value("DEW", 1, "9999", 10.0)})::FLOAT AS dewpoint_c,
          ({value("SLP", 1, "99999", 10.0)})::FLOAT AS slp_hpa,
          ({value("WND", 1, "999", 1.0)})::FLOAT AS wind_dir_deg,
          ({value("WND", 4, "9999", 10.0)})::FLOAT AS wind_speed_ms,
          ({value("VIS", 1, "999999", 1.0)})::FLOAT AS visibility_m,
          ({value("CIG", 1, "99999", 1.0)})::FLOAT AS ceiling_m,
          ({value("AA1", 2, "9999", 10.0)})::FLOAT AS precip_mm,
          {suspect("TMP", 2)} AS temp_q, {suspect("DEW", 2)} AS dew_q,
          {suspect("SLP", 2)} AS slp_q, {suspect("WND", 5)} AS wind_q,
          filename AS source_file
        FROM src
        """
    )
    con.execute(
        f"""
        COPY (
          WITH placed AS (
            SELECT *,
              time_bucket(INTERVAL 1 HOUR, obs_time + INTERVAL 30 MINUTE) AS time,
              (temp_c IS NOT NULL)::INT + (dewpoint_c IS NOT NULL)::INT
                + (slp_hpa IS NOT NULL)::INT + (wind_speed_ms IS NOT NULL)::INT AS n_core,
              CASE report_type {priority} ELSE 99 END AS type_rank
            FROM parsed
            WHERE obs_time IS NOT NULL AND station_id IS NOT NULL
              AND report_type NOT IN ('SOD', 'SOM')
          ),
          ranked AS (
            SELECT *,
              row_number() OVER (
                PARTITION BY station_id, time
                ORDER BY n_core DESC, abs(epoch(obs_time) - epoch(time)), type_rank, obs_time
              ) AS rank,
              count(*) OVER (PARTITION BY station_id, time) AS n_reports
            FROM placed
          )
          SELECT station_id, time, obs_time, latitude, longitude, elevation_m, report_type,
                 n_reports::SMALLINT AS n_reports,
                 temp_c, temp_q + {out_of_range("temp_c", "temp_c")} AS temp_flag,
                 dewpoint_c, dew_q + {out_of_range("dewpoint_c", "dewpoint_c")} AS dewpoint_flag,
                 slp_hpa, slp_q + {out_of_range("slp_hpa", "slp_hpa")} AS slp_flag,
                 wind_dir_deg, wind_speed_ms, wind_q AS wind_speed_flag,
                 visibility_m, ceiling_m, precip_mm, source_file
          FROM ranked WHERE rank = 1
          ORDER BY station_id, time
        ) TO '{out}' (FORMAT parquet, COMPRESSION zstd)
        """
    )
    rows_in = con.execute("SELECT count(*) FROM parsed").fetchone()
    rows_out = con.execute(f"SELECT count(*) FROM '{out}'").fetchone()
    assert rows_in is not None and rows_out is not None
    return {"rows_in": int(rows_in[0]), "rows_out": int(rows_out[0])}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--years", required=True)
    ap.add_argument("--work", required=True, help="Scratch folder for downloads and output")
    ap.add_argument("--limit_files", type=int, default=0)
    ap.add_argument("--threads", type=int, default=32, help="Download threads")
    ap.add_argument("--source_dir", default=None, help="Use local files, skip the download")
    args = ap.parse_args()

    work = Path(args.work)
    work.mkdir(parents=True, exist_ok=True)
    result: dict[str, object] = {"years": parse_years(args.years), "engine": duckdb.__version__}

    if args.source_dir:
        raw_dir = Path(args.source_dir)
        result["download_seconds"] = 0.0
    else:
        raw_dir = work / "raw"
        files = inventory.list_source(SOURCE, parse_years(args.years))
        if args.limit_files:
            files = files[: args.limit_files]
        t0 = time.monotonic()
        result["bytes_in"] = download(files, raw_dir, args.threads)
        result["files_in"] = len(files)
        result["download_seconds"] = round(time.monotonic() - t0, 1)

    con = duckdb.connect(str(work / "baseline.duckdb"))
    con.execute(f"SET temp_directory = '{work / 'tmp'}'")
    t0 = time.monotonic()
    result.update(run_query(con, f"{raw_dir}/*/*.csv", work / "baseline.parquet"))
    result["query_seconds"] = round(time.monotonic() - t0, 1)
    result["output_bytes"] = (work / "baseline.parquet").stat().st_size
    print(json.dumps(result, indent=1))
    (work / "baseline_result.json").write_text(json.dumps(result, indent=1))


if __name__ == "__main__":
    main()
