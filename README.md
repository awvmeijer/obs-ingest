# obs-ingest

[![ci](https://github.com/awvmeijer/obs-ingest/actions/workflows/ci.yml/badge.svg)](https://github.com/awvmeijer/obs-ingest/actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.10%20to%203.13-blue)
![license](https://img.shields.io/badge/license-MIT-green)

An Apache Beam pipeline that turns the public archive of global hourly weather station
reports into a clean dataset with one row per station and hour, and into training samples
cut from it.

The input is NOAA's Global Hourly archive (Integrated Surface Database): about 13,000
station files and 52 GB of CSV for 2024 alone, with records back to 1901. It is real
observation data with real faults. Stations send two or three reports for the same hour.
Values arrive packed with their quality codes, as in `+0261,1`. Sensors get stuck.

## At a glance

| | |
| --- | --- |
| Input processed | 711,411 files, 1.47 TB, 3.9 billion rows, 1901 to 2025 |
| Output | 2.74 billion hourly rows and 23.2 million training samples, 37.2 GB of Parquet |
| Row accounting | exact: every input row is kept, counted as left out, or in the dead-letter file |
| Reproducibility | three full runs on different machines, all 6,429 output files byte-identical |
| Independent check | 16.9 million station-days against GHCN-Daily, 89% of daily maxima within 1 C |
| Compute | 125 jobs on free hosted runners, about 30 minutes wall-clock, no money spent |
| Second provider | Singapore's per-minute feed in the same schema, built and published every night |
| Tests | 51, on real station files and crafted bad rows, plus a live sample run in CI |

## System overview

```mermaid
flowchart LR
  subgraph SRC["Public sources"]
    ISD["NOAA Global Hourly<br/>711,411 CSV files, 1.47 TB"]
    GHCN["GHCN-Daily<br/>independent check"]
    SG["Singapore real-time feed<br/>second provider, per minute"]
  end

  subgraph JOB["One job per year, 125 jobs on free hosted runners"]
    direction TB
    INV["Inventory<br/>list files, pin checksums,<br/>plan changed partitions"]
    BEAM["Beam pipeline<br/>parse, one report per hour,<br/>quality flags"]
    WIN["Training windows<br/>72 h samples, split by station"]
    XC["Cross-check<br/>Beam join on station and day"]
    INV --> BEAM --> WIN
    BEAM --> XC
  end

  subgraph OUT["Outputs per year"]
    direction TB
    AN["Analysis layer<br/>2.74 billion rows, 28.8 GB"]
    TR["Training layer<br/>23.2 million samples, 8.4 GB"]
    MAN["Run manifest and dead letters<br/>exact row accounting, checksums"]
    REP["Agreement report<br/>16.9 million station-days"]
  end

  subgraph DAY["Every night, one small job"]
    SGP["Singapore daily pipeline<br/>assemble, one report per hour,<br/>quality flags, rebuild only changed days"]
  end

  ISD --> INV
  SG --> SGP
  SGP --> HUB
  GHCN --> XC
  BEAM --> AN
  BEAM --> MAN
  WIN --> TR
  XC --> REP

  AN --> HUB[("Dataset repository<br/>37.2 GB, one commit per year")]
  TR --> HUB
  MAN --> HUB
  REP --> HUB
  MAN --> REC["run-results branch<br/>records behind every number"]
  TR --> LOAD["Batch loader<br/>numpy batches with masks"]
```

| Part | Where | What it does |
| --- | --- | --- |
| Inventory | `src/obs_ingest/inventory.py` | Lists the source, records a checksum per file, picks the partitions to rebuild |
| Provider adapters | `src/obs_ingest/adapters/` | Turn one provider's files into the common schema, with dead letters for bad rows |
| Daily pipeline | `src/obs_ingest/singapore_daily.py` | A third Beam pipeline: the second provider, one file per day, rebuilt only when readings changed |
| Main pipeline | `src/obs_ingest/pipeline.py` | The Beam graph: one worker call per (year, station bucket) |
| Dedup and quality control | `src/obs_ingest/transforms/` | One report per station and hour, flag bits per value |
| Training windows | `src/obs_ingest/transforms/window.py` | 72-hour samples, split by station, normalisation statistics |
| Cross-check | `src/obs_ingest/crosscheck.py` | A second Beam pipeline that joins the output with GHCN-Daily |
| Publish | `src/obs_ingest/publish.py` | One commit per year to the dataset repository |
| Loader | `src/obs_ingest/loader.py` | Reads the training layer as batches |
| Orchestration | `.github/workflows/backfill.yml` | One job per year, records committed to the `run-results` branch |

**Contents:** [What it does](#what-it-does) ·
[Design](#design-in-one-paragraph) ·
[Run it](#run-it) ·
[Results](#results) ·
[What broke so far](#what-broke-so-far) ·
[Output schema](#output-schema) ·
[Known limits](#known-limits)

**Status.** The whole archive has been processed three times with identical output. A
second provider runs every night. Not yet done: merging station IDs that changed, and a
training layer for stations that report every three hours. The published dataset is private
for now.

This is my first project with Apache Beam. It runs on free hosted runners, not on a managed
cluster. Written with AI-assisted programming.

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
retries, reruns and increments safe. The graph uses only portable Beam features.

The choices and what each one costs are in [docs/design.md](docs/design.md). What I expect
would change on a managed runner such as Dataflow, which I have not run, is in
[docs/managed-runner.md](docs/managed-runner.md).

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
| Wall-clock time, first run | 21 minutes, plus 7 minutes to rerun six failed years |
| Runner time used, first run | 300 job-minutes in total, longest single year 10 minutes |
| Wall-clock time, second run | 30 minutes, no failed years, with the three extra steps below |
| Money spent | 0 |

The second and third runs were full reruns from the source, on different machines, hours
apart. All 6,429 output files have the same checksum in all three runs.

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

| Measure | Whole archive | 2024 only |
| --- | --- | --- |
| Samples kept | 23,150,608 of 84,688,473 possible | 798,390 of 1,588,928 |
| Train | 18,300,026 | 632,915 |
| Validation | 2,352,659 | 78,354 |
| Test | 2,497,923 | 87,121 |
| Size on disk | 8.35 GB | 0.31 GB |
| Reading the train split once, one process | not measured | 2.6 s, 241,000 samples/s |
| Reading it with four processes | not measured | 1.6 s, 405,000 samples/s |

The 2024 job took 5 min 9 s without this layer and between 7 min 34 s and 10 min 8 s with
it, on three different runners of the same type. I have not separated the cost of the
layer from the difference between runners.

Most possible samples are dropped: half in 2024, almost three quarters over the whole
archive. The pipeline counts every possible sample by the share of its 72 hours that have a
usable temperature:

| Hours with a usable temperature | Possible samples | Share |
| --- | --- | --- |
| none | 12,212,741 | 14.4% |
| up to 30% | 28,278,784 | 33.4% |
| 30 to 40% | 13,285,245 | 15.7% |
| 40 to 90% | 7,761,095 | 9.2% |
| 90 to 100% (kept) | 23,150,608 | 27.3% |

So the samples split into two groups with little in between. The 30 to 40 percent band is
where a station that reports every three hours falls (one hour in three). I have not
checked that this is the only cause. "None" is a station with data somewhere in the year
but nothing in that window, for example one that was active for part of the year. Lowering the rule from 90 to 40
percent would add only 9 percent of the possible samples. Using the three-hourly stations
needs a different sample design (a three-hour grid), not a looser threshold. In 2024 half
of all possible samples pass, in 1975 only 11 percent. The rule is a setting
(`--window_min_coverage`).

The loader (`src/obs_ingest/loader.py`) yields numpy batches of shape (batch, 72, 6) with a
mask. The read speed above is decoding and normalising only. Nothing was trained, and I have
not measured it behind a real training loop.

### Cross-check against a second provider

`src/obs_ingest/crosscheck.py` is a second Beam pipeline. It turns the hourly output into
daily maximum and minimum temperature per station and joins it with GHCN-Daily, a separate
NOAA product with its own processing. The join key is the WBAN number that United States
stations carry in both datasets. Unlike the main pipeline, this one does shuffle data rows.

What to expect: GHCN-Daily takes the extremes from the continuous record, an hourly report
can miss the peak. So the hourly maximum should be equal or a little lower, and the hourly
minimum equal or a little higher.

| Decade | Stations | Days compared | Max: mean difference | Max: within 1 C | Min: mean difference | Min: within 1 C |
| --- | --- | --- | --- | --- | --- | --- |
| 1930s | 4 | 2,896 | -0.13 | 92% | +0.47 | 69% |
| 1940s | 585 | 468,772 | -0.28 | 88% | +0.44 | 81% |
| 1950s | 591 | 1,828,412 | -0.27 | 90% | +0.38 | 85% |
| 1960s | 480 | 1,148,441 | -0.20 | 92% | +0.29 | 88% |
| 1970s | 425 | 1,110,424 | -0.29 | 88% | +0.33 | 86% |
| 1980s | 429 | 1,397,876 | -0.32 | 89% | +0.35 | 86% |
| 1990s | 505 | 1,491,520 | -0.38 | 88% | +0.38 | 85% |
| 2000s | 1,114 | 2,716,158 | -0.40 | 89% | +0.45 | 83% |
| 2010s | 1,252 | 4,231,446 | -0.42 | 89% | +0.43 | 86% |
| 2020s | 1,394 | 2,502,115 | -0.41 | 89% | +0.41 | 86% |
| All years | 1,394 | 16,898,060 | -0.36 | 89% | +0.40 | 85% |

Differences are the hourly pipeline minus GHCN-Daily in degrees Celsius. "Stations" is the
largest number compared in any one year of the decade. A day is compared when it has at
least 22 usable hourly temperatures. The sign and size are what the reasoning above
predicts, in every decade. For 2024 the join takes about one minute on a runner.

Limits of this check: it covers United States stations only, temperature only, and it takes
the local day from the station's longitude, not from its legal time zone. It says the parsing,
units, timestamps and dedup rule are sound for those stations. It does not validate the
other variables or the rest of the world.

### A second provider, every night

`src/obs_ingest/adapters/singapore_realtime.py` reads Singapore's real-time weather feed
(data.gov.sg). It is shaped nothing like the first provider: one response page holds one
variable for all stations, readings come once a minute, rain comes as five-minute totals
from a larger set of stations, and there is no pressure or dew point. The adapter joins the
pages into one row per station and minute. From there the same dedup, quality control and
output schema apply.

What the second provider forced:

- The first pipeline assumes one file is one station and one year. That is a property of
  the first provider, not of the problem. The second provider got its own small pipeline
  with a day as the unit, and reuses the schema, the dedup rule, the quality checks, the
  writer and the accounting.
- Accounting is by reading here. Every station value in every page is used in a row, a
  duplicate, part of an hour of rain with a missing step, a reading after 23:30 that belongs
  to the next day's first hour, or a dead letter. The run fails otherwise.
- A day is rebuilt only when its parsed readings changed. The checksum is over the readings,
  not the raw bytes, so a different page split is not a change and a corrected value is.
- A changed unit is refused, not converted. Wind arrives in knots. If the feed ever says
  anything else, every reading of that page goes to the dead-letter file.

First run on a hosted runner, two days
([record](../../tree/run-results/results/singapore-20261215T032358Z)):

| Measure | Value |
| --- | --- |
| Readings in | 246,816 from 488 pages |
| Used in rows | 240,417 |
| Belong to the next day's first hour | 6,205 |
| Rain steps of an incomplete hour | 194 |
| Duplicates, dead letters | 0, 0 |
| Station-minute rows assembled | 56,971 |
| Hourly rows out | 4,323 for 92 stations |
| Build time | 6 seconds. Fetching the pages took 22 minutes, see below |

The real data has gaps: three one-minute readings were missing for every station on the
sample day, each at 12 minutes past the hour.

A workflow runs this every night at 01:30 Singapore time for the last two full days, so a
late or corrected reading for the day before leads to a rebuild of that one day. An hourly
value is the reading nearest the hour, not an average. Dew point is derived from temperature
and relative humidity, not measured.

### Published dataset

Each year job uploads its output to a dataset repository on the Hugging Face Hub, one commit
per year: 37.2 GB in 17,575 files for the whole archive (analysis layer, training layer,
run manifests, dead letters, cross-check summaries and the inventory state). A rerun of a
year replaces exactly that year. The repository is private for now.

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
- **The cross-check found a bug, in the cross-check.** The first full run agreed with
  GHCN-Daily on 88 percent of days from 1970 on and on about 25 percent before. A break at
  exactly 1 January 1970 is not weather. Timestamps before 1970 are negative numbers, and
  the integer division that turns seconds into days rounded them towards zero, which put
  every earlier moment on the wrong day. Fixed with a test, and the years before 1970 were
  rerun. The main pipeline was not affected: the rerun reproduced every analysis and
  training file of those years byte for byte.
- **Hugging Face allows 128 commits per hour.** The full run made 125 commits and passed.
  The rerun of 40 years right after it did not: 20 years waited and then gave up. Worse,
  those jobs still showed green, because the upload was piped into `tee` and the pipe hid
  the exit code. The step now fails properly, and the 20 years were uploaded again later.
- **The second provider's API refused the first request.** It answers 403 to the default
  client name of Python's standard library. Fixed by sending a client name. Then it limited
  the request rate: 732 pages took 22 minutes because of waits and retries. The nightly job
  now fetches 500 pages instead and reports how many requests it had to retry.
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
  crosscheck.py  second Beam pipeline: daily extremes joined with GHCN-Daily
  singapore_daily.py  third Beam pipeline: the second provider, one file per day
  publish.py     uploads one year to the dataset repository, one commit per year
  inventory.py   source listing, change detection, partition planning
  pipeline.py    the Beam graph and the command line
tests/           unit tests on real and crafted bad rows, end-to-end runs
baseline/        the same job in plain DuckDB, for comparison
bench/           read-speed benchmark for the training layer
scripts/         run summary and aggregation
docs/            results.json (the numbers behind this page), design notes, dataset card
.github/         CI and the backfill workflow
```

## Known limits

- Two providers, two pipelines. The archive pipeline and the daily pipeline share the
  schema and the transforms but not the graph. A third provider would show whether a common
  graph is worth building.
- The nightly run covers the second provider only. For the first provider the incremental
  logic is there and tested (only partitions with a new, changed or removed file are
  rebuilt), but as of December 2026 its bucket has no files for 2026 and the 2025 files I
  sampled were last written in October 2025, so a nightly job would have nothing to do.
- The second provider has no training layer, and its nightly job has run only a few times.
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

- NOAA Global Hourly (Integrated Surface Database), from the NOAA Open Data Dissemination
  bucket `noaa-global-hourly-pds` on AWS.
- NOAA GHCN-Daily, from the bucket `noaa-ghcn-pds` on AWS, for the cross-check.
- Real-time weather readings from the National Environment Agency of Singapore, through
  data.gov.sg.

Each provider has its own terms of use. Check them before reusing the data.
