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

RESULTS_PLACEHOLDER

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
