# obs-ingest

An Apache Beam pipeline that turns the public archive of global hourly weather station
reports into a clean dataset with one row per station and hour, ready to cut into training
samples.

The input is NOAA's Global Hourly archive (Integrated Surface Database): about 13,000
station files and 52 GB of CSV for 2024 alone, with records back to 1901. It is real
observation data with real faults. Stations send two or three reports for the same hour.
Values arrive packed with their quality codes, as in `+0261,1`. Sensors get stuck. Recent
files are rewritten when late reports come in.

**Status: early.** The pipeline runs end to end and is tested. One full year has been
processed on a free hosted runner. The full archive is next.

This is my first project with Apache Beam. It runs on free compute (a laptop and GitHub's
hosted runners), not on a managed cluster. Written with AI-assisted programming.

## What it does

```
inventory        list the source, pin every file's checksum, find what changed
  -> group       file metadata by (year, bucket of stations)
  -> partition   fetch, parse, deduplicate, quality control, write one Parquet file
       -> dead letters   rows that could not be parsed, with the reason
       -> summaries      row counts, flag counts, checksums
  -> manifest    exact row accounting, inputs, code commit, output checksums
```

- **Nothing is dropped without a record.** For every run, rows in = rows kept + extra reports
  for the same hour + provider summary rows + dead letters. The run fails if that is not exact.
- **Flag, never delete.** Quality control adds flag bits per value (provider says suspect, out
  of physical range, spike, stuck sensor, malformed). Values stay as they are. Whoever builds a
  training set decides which flags to exclude.
- **One report per station and hour**, picked by a written rule: most core variables present,
  then closest to the hour, then report type. Values are not merged across reports, so every
  output row traces back to exactly one input row.
- **Reruns are byte-identical.** Same input files and same library versions give the same
  Parquet bytes. A test checks this.
- **Daily increments.** The inventory compares checksums with the last run. Only partitions with
  a new, changed or removed file are rebuilt.
- **Pinned inputs.** Workers request exactly the file version the inventory saw. If a file is
  rewritten during a run, that partition fails loudly instead of mixing versions.
- **Lineage.** The run manifest lists, for every output file, its input files with checksums,
  the code commit and the output checksum.

## Design in one paragraph

The source is already split by station and year, and every step that needs neighbouring rows
(deduplication, spike and stuck-sensor checks) needs them per station. So the shuffle moves
only file metadata, a few hundred bytes per file, and the heavy data stays inside one worker
call per partition. A partition is a pure function of its input files, which is what makes
retries, reruns and increments safe. The same graph runs unchanged on Beam's local runner and
on any distributed runner.

## Run it

```bash
pip install -e ".[dev]"
pytest -q

# 40 real station files from 2024, straight from the public bucket, no account needed
obs-ingest --years 2024 --output out --limit_files 40 --buckets 4
python scripts/summarise_run.py out/_runs/*/manifest.json
```

Run it again and it reports that nothing changed. Add `--force` to rebuild everything and
compare checksums.

## First numbers

All of 2024, in one job on one GitHub-hosted runner (4 cores, 16 GB), with Beam's local
runner. The run record is on the `run-results` branch under
`results/2026-12-14b-year-2024-2024/`.

| Measure | Value |
| --- | --- |
| Input | 13,345 station files, 51.88 GB of CSV |
| Rows in | 130,222,106 |
| Rows out | 75,986,291 (one per station and hour) |
| Extra reports in the same hour | 53,573,523 (41 percent of rows in) |
| Provider summary rows | 662,292 |
| Dead letters | 0 |
| Row accounting | exact: 75,986,291 + 53,573,523 + 662,292 + 0 = 130,222,106 |
| Output | 0.76 GB of Parquet in 64 partitions |
| Wall-clock time | 5 min 9 s |
| Throughput | 168 MB/s and 422,000 rows/s |
| Peak memory | 8.4 GB |
| Money spent | 0 |

Flags on the kept rows:

| Variable | Present | Provider suspect | Out of range | Spike | Stuck sensor |
| --- | --- | --- | --- | --- | --- |
| Temperature | 73,794,595 | 124,597 | 0 | 635 | 34,088 |
| Dew point | 69,660,745 | 89,380 | 0 | 174 | 38,122 |
| Sea level pressure | 47,650,696 | 30,035 | 0 | 5 | 1,376 |
| Wind speed | 72,891,783 | 7,969 | 0 | not checked | not checked |
| Precipitation | 22,326,053 | 75,397 | 553 | not checked | not checked |

What this already says: one modest machine gets through a year of this archive in five
minutes, so at this size the work is bound by download speed and layout, not by cluster size.
Splitting the archive by year across parallel jobs is enough. A single-machine DuckDB baseline
will be added to check that claim from the other side.

## What broke so far

- **A five-minute wall.** The first full-year run died at exactly 300 seconds with
  `DEADLINE_EXCEEDED`. Beam's portable runners stop listening to the job after
  `--job_server_timeout`, 300 seconds by default, although the help text says the limit does
  not apply to run time. The pipeline now raises it. The run that died was within seconds
  of finishing.
- **Download, not parsing, was the slow step.** Parsing runs at about 100 MB/s per core.
  One connection to the bucket was far slower than that in development. Each partition now
  fetches its files on several threads and still consumes them in file order, so the output
  bytes did not change.

## Output schema

One row per station and hour, sorted by station and time, in
`analysis/year=YYYY/bucket=NNN.parquet`.

| Column | Meaning |
| --- | --- |
| `station_id` | Provider station ID |
| `time` | The hour this row stands for, UTC |
| `obs_time` | When the chosen report was actually made, UTC |
| `latitude`, `longitude`, `elevation_m` | Station position as given in the file |
| `report_type` | Type of the chosen report, for example FM-15 (METAR) or FM-12 (SYNOP) |
| `n_reports` | How many reports existed for this station and hour |
| `row_flags` | Bit 1: another report had exactly the same timestamp |
| `temp_c`, `dewpoint_c`, `slp_hpa`, `wind_dir_deg`, `wind_speed_ms`, `visibility_m`, `ceiling_m`, `precip_mm` | Values. Null when missing |
| `*_flag` | Flag bits for the value: 1 provider suspect, 2 out of range, 4 spike, 8 stuck sensor, 16 malformed |
| `precip_hours` | Period the precipitation amount covers |
| `source_file` | The input file the row came from |

## Repository layout

```
src/obs_ingest/
  adapters/      one module per data provider, all producing the same schema
  transforms/    dedup and quality control, pure functions on Arrow tables
  inventory.py   source listing, change detection, partition planning
  pipeline.py    the Beam graph and the command line
tests/           unit tests on real and crafted bad rows, end-to-end runs
scripts/         run summary
.github/         CI and the backfill workflow
```

## Known limits

- One provider so far. The adapter contract is in `adapters/base.py`.
- Station IDs that changed over time are not merged yet.
- The stuck-sensor check will also flag real weather that holds a rounded value for a full
  day. The flag counts show how often that happens.
- Not run on a managed cluster. The pipeline uses only portable Beam features, so that is a
  change of options, not a rewrite, but I have not done it.

## Data

NOAA Global Hourly (Integrated Surface Database), from the NOAA Open Data Dissemination
bucket `noaa-global-hourly-pds` on AWS. NOAA data is open for any use.
