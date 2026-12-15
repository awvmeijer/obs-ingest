# Design notes

Why the pipeline looks the way it does, and what each choice costs.

## 1. The shuffle moves file names, not rows

The source is one CSV file per station and year. Every step that needs neighbouring rows
needs them per station: picking one report per hour, the spike check, the stuck-sensor check,
cutting training samples. So a partition is defined as (year, bucket of stations), the
`GroupByKey` groups file metadata by partition, and one worker call reads, cleans and writes
one partition.

- Gain: the shuffle carries a few hundred bytes per file instead of 3.9 billion rows. A
  partition is a pure function of its input files, so retries and reruns cannot produce
  duplicates or mixed output.
- Cost: one partition must fit in the memory of one worker. The largest year peaks at about
  9 GB in one process. If one station-year or one bucket grew past a worker, this design
  would need more buckets (a setting) or a streaming parse inside the partition (a rewrite
  of one function).
- Cost: the unit of an increment is a partition. One changed station file rebuilds its
  bucket for that year, about 1/64 of the year.

The cross-check pipeline is the opposite case. It joins two datasets that are not laid out
the same way, so it uses a real `CoGroupByKey` on (station, day) and shuffles rows.

## 2. Vectorised work inside a step, Beam between steps

Rows are never Python objects in the main pipeline. A step receives file names and works on
Arrow tables with pyarrow and numpy. Beam does what it is for here: spreading partitions,
retrying, combining summaries.

- Gain: parsing runs at about 100 MB/s per core.
- Cost: Beam's own row-level tools (schemas, SQL, windowing) are not used, and Beam's
  metrics see partitions, not rows. Row counts are carried in the summaries instead.

## 3. Nothing leaves without a count

For every partition and every run: rows read = rows kept + extra reports for an hour that
already has one + provider summary rows + rows that could not be parsed. The run fails if
that is not exact. Rows that could not be parsed go to a dead-letter file with the reason
and the source file.

- Gain: a silent drop is impossible, and a new failure shows up as a number that moved.
- Cost: none worth naming. It is a few integers per partition.

## 4. Flag, never delete or repair

Quality control sets bits per value. It does not change values and does not drop rows. The
training layer then decides which bits exclude a value.

- Gain: the analysis layer stays a faithful record, and a different training set can make
  a different choice without reprocessing 1.47 TB.
- Cost: every reader must look at the flags. A reader who ignores them gets the bad values.

## 5. One report per hour, chosen, not merged

When a station has several reports for one hour, one is kept by a fixed rule: most core
variables present, then closest to the hour, then report type, then position in the file.

- Gain: every output row traces to exactly one input row, and the rule is deterministic.
- Cost: a value that only a discarded report carried is lost for that hour. 1.1 billion
  reports are counted as extra for this reason.

## 6. Determinism as a tested property

Same input files and same library versions give the same Parquet bytes. Files are read in
sorted order even though they are fetched in parallel, and output settings are fixed. The
manifest stores a checksum per output file.

- Gain: "did anything change" is a checksum comparison. Three full runs of the archive on
  different machines produced 6,429 identical files.
- Cost: a new pyarrow version can change the bytes without changing the data. The manifest
  records the pyarrow version for that reason.

## 7. Pinned inputs

The inventory lists the source once and records each file's checksum. Workers ask for
exactly that version. If a file changed in between, the request fails and the partition
fails.

- Gain: no partition is ever built from a mix of old and new files.
- Cost: a source that changes during a run causes a failed partition that has to be run
  again.

## 8. Free runners instead of a cluster

The archive was processed as 125 independent year jobs on hosted CI runners, each running
the Beam pipeline on Beam's local runner. See `docs/managed-runner.md` for what a managed
runner would change.

- Gain: no cost, and the per-year manifests make a failed year cheap to rerun.
- Cost: this shows the pipeline is correct and partitioned well. It does not show that I
  have operated a distributed runner, autoscaling or a worker fleet. I have not.

## What I would do next

- Build a second training layer on a three-hour grid, for the stations that report every
  three hours. They are 16 percent of all possible samples and the hourly rule drops them.
- Merge station IDs that changed over time, using NOAA's station history file.
- Add a second provider to the main schema through the adapter contract.
- Run the same graph on a managed runner once, to replace the reasoning in
  `docs/managed-runner.md` with measurements.
