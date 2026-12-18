---
pretty_name: Global hourly weather station observations, cleaned (1901 to 2025)
license: other
task_categories:
- time-series-forecasting
tags:
- weather
- observations
- climate
size_categories:
- 1B<n<10B
configs:
- config_name: training
  default: true
  data_files:
  - split: train
    path: training/split=train/**/*.parquet
  - split: validation
    path: training/split=validation/**/*.parquet
  - split: test
    path: training/split=test/**/*.parquet
- config_name: analysis
  data_files:
  - split: all
    path: analysis/**/*.parquet
---

# Global hourly weather station observations, cleaned

NOAA's Global Hourly archive (Integrated Surface Database), 1901 to 2025, processed into one
row per station and hour, plus fixed-length training samples cut from it. Produced by the
[obs-ingest](https://github.com/awvmeijer/obs-ingest) pipeline. Every number here comes from
the run manifests stored next to the data under `_runs/`.

| | |
| --- | --- |
| Source | 711,411 station files, 1,468.8 GB of CSV |
| Rows read | 3,902,480,175 |
| Rows in the analysis layer | 2,740,883,768 |
| Left out, with a count | 1,145,484,723 extra reports for an hour that already has one, 16,111,683 provider summary rows, 1 unreadable row |
| Training samples | 23,150,608 (train 18,300,026, validation 2,352,659, test 2,497,923) |
| Size | 37.2 GB of Parquet |

## What is in the repository

```
analysis/year=YYYY/bucket=NNN.parquet                 one row per station and hour
training/split=<split>/year=YYYY/bucket=NNN.parquet   72-hour samples
crosscheck/year=YYYY/                                  comparison with GHCN-Daily
_runs/year=YYYY/manifest.json                          inputs, counts, checksums, code commit
_runs/year=YYYY/dead_letter.jsonl                      rows that could not be parsed
_state/year=YYYY/inventory.jsonl                       source files and checksums used
providers/singapore/analysis/date=YYYY-MM-DD.parquet   second provider, same columns, added nightly
providers/singapore/raw/YYYY-MM-DD.tar.gz              its raw response pages as fetched
```

A bucket is a fixed group of stations: `crc32(station_id) % 64`.

## Analysis layer

One row per station and hour, sorted by station and time.

| Column | Meaning |
| --- | --- |
| `station_id` | Provider station ID (USAF and WBAN numbers, 11 characters) |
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

Values are flagged, never removed or changed. When a station sent several reports for one
hour, one is kept by a fixed rule (most core variables present, then closest to the hour,
then report type). Values are not merged across reports.

## Training layer

One row per sample: 72 consecutive hours of one station, aligned to 00 UTC on 1 January, not
crossing a year boundary.

| Column | Meaning |
| --- | --- |
| `station_id`, `start_time`, `latitude`, `longitude`, `elevation_m` | Where and when |
| `temp_c`, `dewpoint_c`, `slp_hpa`, `wind_speed_ms`, `wind_dir_deg`, `precip_mm` | 72 hourly values each. Empty where the hour is missing or the value carries a flag |

A sample is kept when at least 90 percent of its hours have a usable temperature. That rule
keeps 27 percent of all possible samples. Stations that report every three hours never pass
it. The split is by a hash of the station ID,
so a station is in one split only.

Mean and standard deviation over the train split:

| Variable | Values | Mean | Standard deviation |
| --- | --- | --- | --- |
| `temp_c` | 1,303,101,528 | 11.869 | 11.954 |
| `dewpoint_c` | 1,228,154,775 | 6.023 | 10.952 |
| `slp_hpa` | 845,713,162 | 1015.146 | 8.892 |
| `wind_speed_ms` | 1,275,054,822 | 3.607 | 2.879 |
| `wind_dir_deg` | 1,094,361,250 | 192.609 | 101.362 |
| `precip_mm` | 378,625,207 | 0.365 | 3.193 |

Wind direction is an angle. Use its sine and cosine, not the mean and standard deviation in the `wind_dir_deg` row.

## Load it

```python
from datasets import load_dataset

samples = load_dataset(
    "awvmeijer/obs-ingest-global-hourly", "training", split="validation", streaming=True
)
print(next(iter(samples))["temp_c"][:6])
```

```python
import duckdb

duckdb.sql("""
    select station_id, count(*) as hours, avg(temp_c) as mean_temp
    from 'hf://datasets/awvmeijer/obs-ingest-global-hourly/analysis/year=2024/*.parquet'
    where temp_flag = 0
    group by station_id order by hours desc limit 5
""").show()
```

## Checks behind the numbers

- Row accounting is exact for every partition and in total: rows read = rows kept + extra
  reports + provider summary rows + unreadable rows.
- The archive was processed three times from the source, on different machines. All 6,429 analysis
  files had the same checksum every time.
- Daily maximum and minimum temperature from this data were compared with GHCN-Daily for up
  to 1,394 United States stations and 16.9 million station-days. The hourly maximum is on
  average 0.36 C lower and within 1 C on 89 percent of days. The hourly minimum is 0.40 C
  higher and within 1 C on 85 percent. That is what hourly sampling of a continuous record
  should give.

## Limits

- Station IDs that changed over time are not merged. One physical station can appear under
  two IDs.
- The stuck-sensor flag also catches real weather that holds a rounded value for a full day.
- The cross-check covers United States stations and temperature only.
- No model was trained on the training layer. The 72 hours, the 90 percent rule and the
  choice of variables are defaults, not tuned choices.
- The second provider is added nightly from 12 December 2026 on. There is no history
  before that date and no training layer for it.
- The source bucket had no files for 2026 when this was built, and the 2025 files sampled
  were last written in October 2025.

## Source and terms

NOAA Global Hourly (Integrated Surface Database), from the NOAA Open Data Dissemination
bucket `noaa-global-hourly-pds`. This repository is a processed copy, not an official NOAA
product. Check NOAA's terms for the Integrated Surface Database before reusing it,
especially for data from outside the United States.

Built with AI-assisted programming.
