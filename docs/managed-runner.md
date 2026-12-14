# Running on a managed runner (written, not run)

**I have not run this pipeline on Dataflow or any other managed runner.** This page is my
reading of what would change, based on the code and on Beam's documentation. Treat every
statement here as a plan to verify, not as a result.

## What should carry over unchanged

- The graph. It uses `Create`, `GroupByKey`, `ParDo` with tagged outputs, `CoGroupByKey`,
  `CombinePerKey` and text output. No runner-specific transforms.
- Reads. Workers fetch source files over HTTPS with the standard library.
- Writes. Output goes through Beam's `FileSystems`, so a `gs://` output path is accepted by
  the code as it is.
- Retries. A partition is a pure function of pinned input files and writes to a fixed path,
  so a retried or duplicated bundle rewrites the same bytes.

## What would have to change

1. **Options.** `--runner=DataflowRunner --project=... --region=... --temp_location=gs://...`
   and `--output=gs://...`.
2. **Dependencies on workers.** pyarrow and numpy must be on the workers at the same
   versions as on the launcher. That needs a custom SDK container image, or
   `--requirements_file`. Byte-identical output depends on the pyarrow version, so I would
   pin it in an image.
3. **Inventory state.** The state file is read and written with local file calls in the
   launcher. For `gs://` output it is skipped today. It needs to go through `FileSystems`
   too, or the increment logic has no memory.
4. **Atomic writes.** The code writes to a temporary name and renames. On a local disk a
   rename is atomic. On object storage it is a copy and a delete. A reader could see the
   final name missing for a moment during a rewrite. Writing a new object under the final
   name directly is atomic on Cloud Storage and would be the better choice there.
5. **Worker memory.** One process peaked at about 9 GB for the largest year with 64 buckets
   per year, because several partitions were in flight at once on one machine. On a managed
   runner each worker handles fewer partitions at a time, but the machine type and the
   number of threads per worker still have to leave room for the largest partition. I
   would start with high-memory workers and measure.
6. **Fan-out after `Create`.** Runners may fuse `Create` with what follows. Here the
   `GroupByKey` already breaks fusion before the heavy step, so partitions should spread
   across workers. The cross-check has a `Reshuffle` for the same reason. To verify on the
   job graph.
7. **The final manifest step** collects all partition summaries into one element. For the
   whole archive that is 6,429 small dictionaries with their input lists, a few hundred MB
   at most. Fine on one worker, but it is the one place that does not scale with workers.
8. **The cross-check reads the GHCN-Daily year file in one step.** One file per year is
   small enough (under 200 MB compressed). A much larger second dataset would need a
   splittable read.

## What I would measure first

- Wall-clock time and worker-hours for one recent year, against the 5 to 10 minutes on a
  4-core hosted runner.
- Whether autoscaling helps at all, given that the work is 64 similar partitions per year.
- Peak memory per worker by machine type.
- Cost per TB of input, from the job's own metrics.

## Numbers from the runs that did happen

For sizing only: the whole archive took 25.8 hours of partition time summed over all
partitions, on 4-core machines that each ran one year at a time, reading 1,468.8 GB.
