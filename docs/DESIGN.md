# Design notes

## What is being compared

Open table formats put a transaction log and a set of immutable Parquet files on object storage.
Reads are cheap and appends are cheap. The expensive operation is the one a database does without
thinking: change one row. The file that holds the row cannot be edited, so the format has to
(1) find which file holds the key, (2) either rewrite that file or record the change beside it, and
(3) later merge the two. Strata measures what each format pays for that, with the same data going
into every format.

## The pieces

```
WorkloadSpec ──► WorkloadGenerator ──► initial load + batches (Parquet on object storage)
                                              │ the same bytes are replayed into every format
                                              ▼
                       TableFormatWriter  (one interface, one class per format)
          ┌────────────┬───────────────┬──────────────┬──────────────┐
     HudiWriter   IcebergWriter    DeltaWriter    ReferenceWriter
   CoW/MoR × index   CoW/MoR         ± deletion       plain Parquet,
                                      vectors         rewritten in full
                                              │
                                              ▼
              Experiment: per batch  ─►  ObjectStore listing before/after (bytes written)
                                         ReadProbe (point lookup, selective scan, aggregate)
                                         results/*.jsonl  ─►  scripts/report.py  ─►  docs/
```

**The workload is a pure function.** Every column is a hash of `(seed, id, version)`, and a batch
picks its updates, deletes and inserts by hashing ids into buckets. Nothing uses a stateful random
generator, so two runs with the same `WorkloadSpec` produce the same bytes, and a difference in a
result is a difference in the format. The batches are written to object storage once and every format
reads them back.

**One interface for every format.** `TableFormatWriter` has `bootstrap`, `apply`, `maintain` and
`read`. The experiment loop only calls those, so it cannot treat one format differently by accident.
Adding a format is one class and one line in `Formats`.

**Correctness before speed.** `ReferenceWriter` is not a table format. It keeps plain Parquet and
rewrites everything on every batch, which is slow and obviously right. `scripts/check.sh` (and
`FormatsAgreeTest` in CI) runs the same batches into every format and requires the same row count and
content checksum as the reference, for random and for ordered keys. A format that dropped or kept a
row would make its speed meaningless.

## What is measured

| Metric | How |
|---|---|
| Batch time | wall clock around `apply`, which includes the format's own cleaning |
| Maintenance time | wall clock around `maintain` (compaction, `OPTIMIZE`, `rewrite_data_files`), reported separately because it can run off the write path |
| Bytes written | list the table prefix before and after the batch; every object with a new name or a changed size or timestamp counts. Data files (base, log and delete files) are counted apart from metadata (timeline and metadata table, manifests, the Delta log) |
| Write amplification | data bytes written ÷ bytes of the incoming batch as Parquet |
| File counts | data files on storage, and data files a query reads right now |
| Read latency | a point lookup of 20 keys, a scan selecting about 0.5% of rows, and a full aggregate; one warm-up then the median of three, through Spark SQL |

## Choices that matter, and why

- **The table is not partitioned.** That is the hardest case for the Hudi Bloom index: every incoming
  key has to be checked against the files of the whole table.
- **The initial load is not sorted.** A sorted bulk insert gives every file a narrow key range, which
  makes Bloom range pruning work and hides the effect under study. Production tables arrive in
  arrival order, so the load does too (`hoodie.bulkinsert.sort.mode=NONE`).
- **Files are small (4 to 16 MB).** A laptop cannot hold enough data to reach the file counts of a
  production table, and what drives index cost is the number of files, not their size. Small target
  file sizes reach a few hundred files with a few hundred MB of data. The files-per-batch trend, not
  the absolute seconds, is the result.
- **Deletes travel inside upserts for Hudi** (`_hoodie_is_deleted`), so a batch is one commit; Iceberg
  and Delta use one `MERGE`. Each format is used the way its own documentation recommends.
- **Each run is one format in one JVM,** because the formats' Spark extensions do not share a session.

## What this does not claim

- It is one machine (an 8-core laptop with 8 GB of memory), one S3-compatible store (MinIO) and one
  workload shape. Absolute numbers will not transfer; the shapes should.
- Spark SQL does the reads. Hudi Merge-on-Read is probed through both its snapshot and its
  read-optimized view.
- No format was tuned beyond file size, parallelism and the index choice. A tuned production table
  would do better.
