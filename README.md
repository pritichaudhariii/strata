# Strata

[![CI](https://github.com/pritichaudhariii/strata/actions/workflows/ci.yml/badge.svg)](https://github.com/pritichaudhariii/strata/actions/workflows/ci.yml)

**What does it cost an open table format to change one row?** Strata replays the same seeded inserts,
updates and deletes into Apache Hudi, Apache Iceberg and Delta Lake, as Spark jobs written in Java, and
measures what each batch costs: time, bytes written against bytes changed, files left behind, and how fast
the table reads afterwards.

Open table formats make reads and appends cheap. Changing a row is the expensive operation. The file that
holds it cannot be edited, so the format has to find the file, rewrite it or record the change beside it,
and merge the two later. How a format does those three things decides what an upsert-heavy table costs as
it grows.

## What it found

Measured on GitHub-hosted runners (4 vCPU, 16 GB, local SSD), Spark 3.5 in local mode, Hudi 1.0.2,
Iceberg 1.10.1, Delta Lake 3.3.2. Every number comes from [results/](results/) and can be regenerated from the
**Benchmark** workflow. Each run is a single execution, so treat differences of a few seconds as noise. Full
tables and charts: [docs/RESULTS.md](docs/RESULTS.md).

**Every format ended every workload with exactly the same table as plain Parquet.** That is what makes the
rest worth reading: 18 runs over four workloads, and one row count and content checksum per workload.

### 1. The Hudi Bloom index gets slower as the table grows; the record-level index does not

A Hudi Merge-on-Read table, not partitioned, grows from 2 million to 6 million rows over eight batches that
each update 5% of the table, insert 15% and delete 0.5%. Files are 4 MB so the table reaches a realistic
number of them.

![seconds per batch](docs/e2-index-batch-time.svg)

| Index (random UUID keys) | First update batch | Last update batch | Growth |
|---|---|---|---|
| Bloom | 50 s | 623 s | 12.4x |
| Simple | 21 s | 44 s | 2.1x |
| Record-level (metadata table) | 20 s | 39 s | 1.9x |

By the last batch the Bloom index takes 16 times as long as the record-level index for the same rows, with
1,590 data files on storage. The Bloom cost is the lookup before the write: every incoming key has to be
located in a file, and that grows with the number of files. The write amplification and the files written are
the same across the three indexes, so the whole difference is the lookup.

### 2. Random keys make the Bloom index far more expensive per file

![seconds per batch against files](docs/e2-index-batch-time-vs-files.svg)

The Bloom index skips a file when the incoming key falls outside the file's minimum and maximum key. With
random keys every file spans nearly the whole key space, so nothing is skipped and every file's Bloom filter is
read. With ordered keys a file covers a narrow range. The per-file cost below fits that explanation.

| Bloom index, last update batch | Data files | Time | Per file |
|---|---|---|---|
| Random UUID keys | 1,590 | 623 s | 0.39 s |
| Ordered keys | 4,288 | 119 s | 0.028 s |

Random keys cost about 14 times as much per file. Ordered keys do not make the Bloom index flat, though: it
still grows 5.4x over the run (the record-level index grows 2.7x). A control run where updates and deletes
touch only the newest tenth of the table (experiment E4) did not flatten it either, 13 s to 93 s with ordered
keys. The Bloom runs log `HoodieBloomIndex: fallback to loading column ranges from files` on every update
batch: with `hoodie.bloom.index.use.metadata=false` the index reads each file's key range from its footer,
so even perfect pruning leaves a cost that grows with the file count. The record-level runs never log it.
Reading the ranges from the metadata table instead was not tested.

### 3. Copy-on-write rewrites the table; merge-on-read writes what changed

Same workload (2 million rows, five batches, 5% updates, 2% inserts, 0.5% deletes, random keys) into each format.

![write amplification](docs/e1-formats-write-amp.svg)

| Format | Write amplification | Last batch | Files a query reads | Aggregate after batch 5 |
|---|---|---|---|---|
| Delta Lake | 13.1x | 7.1 s | 6 | 391 ms |
| Hudi Copy-on-Write | 12.5x | 18.1 s | 14 | 196 ms |
| Iceberg copy-on-write | 7.7x | 4.1 s | 8 | 169 ms |
| Hudi Merge-on-Read | 2.2x | 8.7 s | 76 | 1,927 ms (snapshot), 127 ms (read-optimized) |
| Delta Lake, deletion vectors | 0.9x | 7.4 s | 46 | 808 ms |
| Iceberg merge-on-read | 0.6x | 2.1 s | 25 | 201 ms |

Write amplification is bytes written per byte of changed rows. With 5% of the rows spread over every file,
copy-on-write rewrites nearly every file on every batch: 8 to 13 times the changed data. Merge-on-read and
deletion vectors write about what changed, and pay for it when reading: a Hudi Merge-on-Read snapshot query
merges log files and took 1.9 s where its read-optimized view (base files only) took 0.13 s. At this size
Iceberg wrote fastest and Hudi's batches carry the cost of its index and timeline; the Hudi advantage shows
when the table is large and the changes are scattered, which is the first result.

### 4. Compacting off the write path keeps Merge-on-Read reads in check

Hudi Merge-on-Read, record-level index, 10% updates a batch, compaction run as a separate step after
every batch, after every third, or never.

| Compaction | Compaction time (total, off the write path) | Last batch | Snapshot aggregate after batch 8 | Read-optimized aggregate |
|---|---|---|---|---|
| Every batch | 12 s | 7.2 s | 1,986 ms | 95 ms |
| Every third | 18 s | 11.9 s | 2,085 ms | 159 ms |
| Never | none | 12.5 s | 3,893 ms | 152 ms |

Never compacting left the snapshot query about twice as slow, because it merges more log files at read time.

### What this does not show

One machine class, one workload shape, tables on local disk (no object-store latency), Spark SQL doing the
reads and no tuning beyond file size, parallelism and the index choice. The tables are small, so file sizes
are small to reach production-like file counts; the trend with file count is the result, not the absolute
seconds. Each configuration ran once.

## What is in it

- **A seeded workload.** Every column is a pure function of `(seed, id, version)`, so every run replays the
  same bytes. Keys are random (UUID-shaped) or ordered; each batch upserts, inserts and deletes a fixed share
  of the table.
- **One interface, one class per format.** `TableFormatWriter` has `bootstrap`, `apply`, `maintain` and
  `read`. `HudiWriter` (Copy-on-Write or Merge-on-Read, with the Bloom, Simple, Bucket or record-level
  index), `IcebergWriter` (copy-on-write or merge-on-read), `DeltaWriter` (with or without deletion vectors).
- **A correctness gate.** `ReferenceWriter` is plain Parquet rewritten in full by every batch: slow and
  obviously right. Every format must end each workload with the same row count and content checksum, for
  random and ordered keys. A format that dropped or kept a row would make its speed meaningless.
- **Measurements per batch.** Write time, maintenance time (compaction and the like, timed apart because it
  can run off the write path), bytes written found by listing the table before and after, write
  amplification, file counts, and read latency for a point lookup, a selective scan and a full aggregate.

See [docs/DESIGN.md](docs/DESIGN.md) for the choices behind the numbers and what they do not show.

## Run it

Needs JDK 17 and Maven. Spark 3.5 for the benchmark runs (`SPARK_HOME`).

```bash
mvn -B test                      # unit tests, and every format against the reference table
mvn -B -DskipTests package       # the job jar: target/strata-0.1.0-all.jar
scripts/check.sh                 # the same correctness gate from the command line

# one run: Hudi Merge-on-Read with the record-level index, random keys, a growing table
scripts/run.sh run --format hudi-mor-rli --keys uuid --rows 2000000 --batches 8 \
    --update-pct 5 --insert-pct 15 --delete-pct 0.5 --target-file-mb 4 \
    --root file:///tmp/strata --results results/mine.jsonl --label mine

scripts/experiments.sh list      # the runs behind docs/RESULTS.md
python3 scripts/report.py results/*.jsonl --out docs
```

Formats: `scripts/run.sh formats`. Tables go on local disk (`--root file:///...`) or any S3-compatible store
(`--root s3a://bucket`, with `STRATA_S3_ENDPOINT`; `scripts/minio.sh` starts a local MinIO).

The experiments run in parallel on GitHub-hosted runners from the **Benchmark** workflow (Actions tab).

## Layout

```
src/main/java/io/strata/
  workload/   WorkloadSpec, WorkloadGenerator, KeyDistribution
  format/     TableFormatWriter and one class per format
  metrics/    ObjectStore listing, JSON
  read/       ReadProbe
  runner/     Experiment, RunConfig
scripts/      run.sh, check.sh, experiments.sh, report.py, minio.sh
results/      one JSON-lines file per run
docs/         DESIGN.md, RESULTS.md, charts
```

## License

MIT
