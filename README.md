# obs-ingest

An Apache Beam pipeline that turns the public archive of global hourly weather station
reports into a clean dataset with one row per station and hour, ready to cut into training
samples.

The input is NOAA's Global Hourly archive (Integrated Surface Database): about 13,000
station files and 52 GB of CSV for 2024 alone, with records back to 1901. It is real
observation data with real faults. Stations send two or three reports for the same hour.
Values arrive packed with their quality codes, as in `+0261,1`. Sensors get stuck. Recent
files are rewritten when late reports come in.

**Status.** The whole archive, 1901 to 2025, has been processed once: 1.47 TB and 3.9 billion
rows, on free hosted runners, with exact row accounting. The training-sample layer and a
batch loader exist and have been run on all of 2024. Not yet done: a second data provider, a
daily incremental run, and publishing the output dataset.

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

The full-archive run is started by committing a request file under `runs/requests/`. The
workflow fans out one job per year and commits each run's manifest to the `run-results`
branch.

Run it again and it reports that nothing changed. Add `--force` to rebuild everything and
compare checksums.

## Results

### The whole archive

125 jobs, one per year, up to 20 at a time on GitHub-hosted runners (4 cores, 16 GB each),
each running the Beam pipeline with the local runner. Every number below comes from the run
manifests on the `run-results` branch, combined by `scripts/aggregate_runs.py` into
`docs/results.json`.

| Measure | Value |
| --- | --- |
| Years | 1901 to 2025, none missing |
| Input | 711,411 station files, 1,468.8 GB of CSV |
| Rows in | 3,902,480,175 |
| Rows out | 2,740,883,768 (one per station and hour) |
| Extra reports in the same hour | 1,145,484,723 |
| Provider summary rows | 16,111,683 |
| Dead letters | 1 |
| Row accounting | exact, per partition and in total |
| Output | 28.8 GB of Parquet in 6,429 files |
| Wall-clock time | 21 minutes for the first pass, plus 7 minutes to rerun six failed years |
| Runner time used | 300 job-minutes in total, longest single year 10 minutes |
| Money spent | 0 |

The one dead letter in 3.9 billion rows is a 1991 row with binary junk in its remarks field.
It is kept, with its reason, in the run record.

The archive is not one dataset but several eras. Before 1970 almost every station sent one
report per hour or fewer. From 2000 on, roughly 4 in 10 rows are extra reports for an hour
that already has one.

| Decade | Files | GB in | Rows in | Rows out | Share kept |
| --- | --- | --- | --- | --- | --- |
| 1900s to 1920s | 351 | 0.0 | 236,999 | 236,999 | 100% |
| 1930s | 6,627 | 1.5 | 5,749,079 | 5,749,079 | 100% |
| 1940s | 12,502 | 11.3 | 40,503,480 | 40,383,167 | 100% |
| 1950s | 35,064 | 33.7 | 101,155,593 | 100,342,683 | 99% |
| 1960s | 37,869 | 30.7 | 96,549,725 | 95,549,684 | 99% |
| 1970s | 77,333 | 69.1 | 218,889,893 | 203,512,602 | 93% |
| 1980s | 103,464 | 104.7 | 325,956,703 | 291,624,322 | 89% |
| 1990s | 107,447 | 138.0 | 407,521,841 | 358,323,774 | 88% |
| 2000s | 120,375 | 293.6 | 738,521,652 | 502,074,776 | 68% |
| 2010s | 130,197 | 492.2 | 1,231,125,751 | 711,674,515 | 58% |
| 2020s (to 2025) | 80,182 | 293.9 | 736,269,459 | 431,412,167 | 59% |

Flags on the kept rows, whole archive:

| Variable | Present | Provider suspect | Out of range | Spike | Stuck sensor |
| --- | --- | --- | --- | --- | --- |
| Temperature | 2,654,150,239 | 9,959,941 | 187 | 46,217 | 1,190,975 |
| Dew point | 2,511,959,474 | 9,129,895 | 0 | 8,751 | 1,245,350 |
| Sea level pressure | 1,754,496,232 | 2,309,328 | 0 | 2,610 | 169,535 |
| Wind speed | 2,646,607,073 | 230,156 | 0 | not checked | not checked |
| Wind direction | 2,235,553,747 | 6,086 | 0 | not checked | not checked |
| Visibility | 2,152,506,890 | 553,940 | 0 | not checked | not checked |
| Cloud ceiling | 1,829,473,527 | 2,060,132 | 2 | not checked | not checked |
| Precipitation | 769,995,069 | 2,474,416 | 120,917 | not checked | not checked |

### One year, and a baseline

All of 2024 in one job on one runner, against a plain DuckDB version of the same job
(`baseline/duckdb_baseline.py`) on the same kind of runner. Both produce exactly the same
75,986,291 rows. A test checks that they agree on the fixture files too.

| | Beam pipeline | DuckDB baseline |
| --- | --- | --- |
| Input | 13,345 files, 51.88 GB | same |
| Rows in, rows out | 130,222,106 in, 75,986,291 out | same |
| Wall-clock time | 5 min 9 s | 22 min 45 s (4 min 18 s download, 18 min 20 s query) |
| Throughput | 168 MB/s, 422,000 rows/s | 38 MB/s, 95,000 rows/s |
| Peak memory | 8.4 GB | 14.8 GB |
| Also does | spike and stuck-sensor checks, dead letters, pinned inputs, manifest | none of those |

Read this with care. It does not show that Beam is faster than DuckDB. The baseline is the
obvious query, not a tuned one: it reads 13,345 files with different columns into one table and
runs one global window over 130 million rows on a 16 GB machine. The pipeline is faster because
it uses what is known about the data: a station's rows never need rows from another station,
so the work splits into 64 small pieces that each fit in memory. A DuckDB job split the same
way would likely close most of the gap. The point of the baseline is the other direction: it
confirms the row counts independently, and it shows that at this size the layout matters far
more than the engine.

What the numbers say about scale: 1.47 TB went through in 300 runner-minutes on 4-core
machines. This archive does not need a cluster. It needs a partitioning that keeps the shuffle
small, and then any runner that can run 125 independent pieces. On a managed runner the same
graph would spread partitions across workers instead of across jobs.

### Training samples

Each partition is also cut into training samples: 72 consecutive hours of one station, six
variables, with missing or flagged values left empty. A sample is kept when at least 90
percent of its hours have a usable temperature. Stations are assigned to train, validation
or test by a hash of the station ID, so no station is in two splits. The run manifest counts
the samples and carries the mean and standard deviation per variable from the train split
only.

All of 2024, same kind of runner as above
([record](../../tree/run-results/results/2026-12-14e-year-2024-training-2024)):

| Measure | Value |
| --- | --- |
| Samples kept | 798,390 of 1,588,928 possible |
| Train, validation, test | 632,915, 78,354, 87,121 |
| Size on disk | 0.31 GB, one file per partition and split |
| Whole job with this layer | 7 min 34 s (5 min 9 s without, on a different runner of the same type) |
| Reading the train split once, one process | 2.6 s, 241,000 samples/s |
| Reading it with four processes | 1.6 s, 405,000 samples/s |

Half of the possible samples are dropped. I have not broken down why yet. A station that
reports every three hours can never pass a 90 percent rule, so that is the first thing to
check. The rule is a setting (`--window_min_coverage`), not a finding.

The loader (`src/obs_ingest/loader.py`) yields numpy batches of shape (batch, 72, 6) with a
mask. The read speed above is decoding and normalising only. Nothing was trained, and I have
not measured it behind a real training loop.

## What broke so far

- **A five-minute wall.** The first full-year run died at exactly 300 seconds with
  `DEADLINE_EXCEEDED`. Beam's portable runners stop listening to the job after
  `--job_server_timeout`, 300 seconds by default, although the help text says the limit does
  not apply to run time. The pipeline now raises it. The run that died was within seconds
  of finishing.
- **Six years out of 125 failed on a dropped connection.** A connection that closes mid-file
  raises `IncompleteRead`, which is not the error class the retry was catching. Fixed, tested,
  and only those six years were rerun.
- **Download, not parsing, was the slow step.** Parsing runs at about 100 MB/s per core.
  One connection to the bucket was far slower than that in development. Each partition now
  fetches its files on several threads and still consumes them in file order, so the output
  bytes did not change.
- **An option that did nothing.** `--fetch_threads` was parsed and then never passed to the
  worker, so every run used the default of 8. Found while adding the training layer, fixed.
- **Seconds that were milliseconds.** The first version of the training step produced zero
  samples on real data. It read the timestamp column as seconds, but the files store
  milliseconds, so every row fell outside the year. The unit tests now build their input
  with the real output schema.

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
  transforms/    dedup, quality control and training windows, pure functions on Arrow tables
  loader.py      reads the training layer as numpy batches
  inventory.py   source listing, change detection, partition planning
  pipeline.py    the Beam graph and the command line
tests/           unit tests on real and crafted bad rows, end-to-end runs
baseline/        the same job in plain DuckDB, for comparison
bench/           read-speed benchmark for the training layer
scripts/         run summary and aggregation
docs/            results.json, the combined numbers behind this page
.github/         CI and the backfill workflow
```

## Known limits

- One provider so far. The adapter contract is in `adapters/base.py`.
- Station IDs that changed over time are not merged yet.
- The stuck-sensor check will also flag real weather that holds a rounded value for a full
  day. The flag counts show how often that happens.
- Training samples do not cross a year boundary, and a report that rounds to the first hour
  of the next year is left out of them.
- Wind direction is normalised like any other number, although it is an angle. A model
  should use sine and cosine of it instead.
- Not run on a managed cluster. The pipeline uses only portable Beam features, so that is a
  change of options, not a rewrite, but I have not done it.

## Data

NOAA Global Hourly (Integrated Surface Database), from the NOAA Open Data Dissemination
bucket `noaa-global-hourly-pds` on AWS. NOAA data is open for any use.
