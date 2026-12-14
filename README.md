# obs-ingest

An Apache Beam pipeline that turns the public archive of global hourly weather station
reports into a clean dataset with one row per station and hour, ready to cut into training
samples.

The input is NOAA's Global Hourly archive (Integrated Surface Database): about 13,000
station files and 52 GB of CSV for 2024 alone, with records back to 1901. It is real
observation data with real faults. Stations send two or three reports for the same hour.
Values arrive packed with their quality codes, as in `+0261,1`. Sensors get stuck. Recent
files are rewritten when late reports come in.

**Status: early.** The pipeline runs end to end on samples and is tested. The full-year and
full-archive runs are next. Numbers on this page say what they were measured on.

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

Measured on a sample, on a 4-core cloud machine, with Beam's local runner:

| Measure | Value |
| --- | --- |
| Input | 600 station files from 2024, 1.62 GB |
| Rows in | 4,581,529 |
| Rows out | 3,443,116 (one per station and hour) |
| Extra reports in the same hour | 1,138,413 (25 percent of rows in) |
| Dead letters | 0 |
| Output | 36 MB of Parquet in 16 partitions |
| Wall-clock time | 49 s |
| Rerun | byte-identical output, also across two different Beam runners |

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
