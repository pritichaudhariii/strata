package io.strata.runner;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.xxhash64;

import io.strata.Sessions;
import io.strata.format.Formats;
import io.strata.format.TableFormatWriter;
import io.strata.metrics.Json;
import io.strata.metrics.ObjectStore;
import io.strata.read.ReadProbe;
import io.strata.workload.Columns;
import io.strata.workload.WorkloadGenerator;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

/**
 * Replays one workload into one table format and records, for every batch: how long it took, how
 * many bytes it wrote against how many bytes it changed, how many files it left behind, and how
 * fast the table reads.
 */
public final class Experiment {

    private final RunConfig cfg;

    public Experiment(RunConfig cfg) {
        this.cfg = cfg;
    }

    /** Runs the workload and returns the final row count and content checksum. */
    public Summary run() {
        TableFormatWriter writer = Formats.create(cfg.format(), cfg.root(), cfg.options());
        // Iceberg keeps its warehouse under the table location, so one listing covers every file of the table.
        SparkSession spark = Sessions.build(writer.family(), cfg.format(), writer.location());
        try {
            return runWith(spark, writer);
        } finally {
            spark.stop();
        }
    }

    /** Final state of a run. */
    public record Summary(long rows, String checksum) {}

    Summary runWith(SparkSession spark, TableFormatWriter writer) {
        Configuration conf = spark.sparkContext().hadoopConfiguration();
        WorkloadGenerator gen = new WorkloadGenerator(spark, cfg.spec());
        String workloadDir = cfg.root().replaceAll("/+$", "") + "/workload/" + cfg.spec().id();
        ReadProbe probe = new ReadProbe(gen.sampleKeys(20));
        String runId = cfg.label() + "/" + cfg.format();

        // The initial load, kept in object storage so every format replays the same bytes.
        String initialPath = workloadDir + "/initial";
        materialize(conf, spark, gen.initial(), initialPath);
        Dataset<Row> initial = spark.read().parquet(initialPath);

        deleteTable(conf, writer.location());
        ObjectStore.Listing before = ObjectStore.list(conf, writer.location());
        long t0 = System.nanoTime();
        writer.bootstrap(spark, initial);
        long loadMs = ms(t0);
        ObjectStore.Listing after = ObjectStore.list(conf, writer.location());
        record(runId, 0, initial.count(), 0, loadMs, 0, ObjectStore.dataBytes(after.writtenSince(before)),
                ObjectStore.metadataBytes(after.writtenSince(before)), after, writer, spark,
                ObjectStore.bytes(listing(conf, initialPath).files()), cfg.probeEvery() > 0);
        if (cfg.probeEvery() > 0) {
            probes(runId, 0, writer, spark, probe);
        }

        for (int b = 1; b <= cfg.spec().batches(); b++) {
            String batchPath = workloadDir + "/batch-" + b;
            materialize(conf, spark, gen.batch(b), batchPath);
            Dataset<Row> batch = spark.read().parquet(batchPath);
            long logical = ObjectStore.bytes(listing(conf, batchPath).files());
            long rowsOut = batch.count();

            before = ObjectStore.list(conf, writer.location());
            long ta = System.nanoTime();
            writer.apply(spark, batch, b);
            long applyMs = ms(ta);

            long maintainMs = 0;
            if (writer.maintenanceDue(b)) {
                long tm = System.nanoTime();
                writer.maintain(spark, b);
                maintainMs = ms(tm);
            }
            after = ObjectStore.list(conf, writer.location());
            Map<String, ObjectStore.Entry> written = after.writtenSince(before);
            record(runId, b, rowsOut, maintainMs, applyMs, 0, ObjectStore.dataBytes(written),
                    ObjectStore.metadataBytes(written), after, writer, spark, logical,
                    cfg.probeEvery() > 0 && (b % cfg.probeEvery() == 0 || b == cfg.spec().batches()));
            if (cfg.probeEvery() > 0 && (b % cfg.probeEvery() == 0 || b == cfg.spec().batches())) {
                probes(runId, b, writer, spark, probe);
            }
        }

        Summary summary = checksum(writer.read(spark));
        append(Map.of("type", "summary", "run", runId, "format", cfg.format(), "label", cfg.label(),
                "keys", cfg.spec().keys().name().toLowerCase(), "compact_every", cfg.options().compactEvery(),
                "hot", cfg.spec().hot(), "rows", summary.rows(), "checksum", summary.checksum()));
        return summary;
    }

    private void record(String runId, int batch, long batchRows, long maintainMs, long applyMs, long unused,
            long dataBytes, long metaBytes, ObjectStore.Listing after, TableFormatWriter writer,
            SparkSession spark, long logicalBytes, boolean withLive) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", "batch");
        m.put("run", runId);
        m.put("label", cfg.label());
        m.put("format", cfg.format());
        m.put("keys", cfg.spec().keys().name().toLowerCase());
        m.put("compact_every", cfg.options().compactEvery());
        m.put("hot", cfg.spec().hot());
        m.put("batch", batch);
        m.put("batch_rows", batchRows);
        m.put("apply_ms", applyMs);
        m.put("maintain_ms", maintainMs);
        m.put("data_bytes_written", dataBytes);
        m.put("metadata_bytes_written", metaBytes);
        m.put("logical_bytes", logicalBytes);
        m.put("write_amplification", logicalBytes == 0 ? 0.0 : dataBytes / (double) logicalBytes);
        m.put("files_total", ObjectStore.dataFiles(after.files()));
        m.put("table_bytes_total", ObjectStore.dataBytes(after.files()));
        m.put("live_files", withLive ? liveFiles(writer, spark) : -1L);
        append(m);
    }

    private static long liveFiles(TableFormatWriter writer, SparkSession spark) {
        try {
            return writer.liveFiles(spark);
        } catch (RuntimeException e) {
            return -1;
        }
    }

    private void probes(String runId, int batch, TableFormatWriter writer, SparkSession spark, ReadProbe probe) {
        for (var view : writer.views(spark).entrySet()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("type", "probe");
            m.put("run", runId);
            m.put("label", cfg.label());
            m.put("format", cfg.format());
            m.put("keys", cfg.spec().keys().name().toLowerCase());
            m.put("compact_every", cfg.options().compactEvery());
            m.put("hot", cfg.spec().hot());
            m.put("batch", batch);
            m.put("view", view.getKey());
            m.putAll(probe.run(view.getValue()));
            append(m);
        }
    }

    static Summary checksum(Dataset<Row> table) {
        Column[] cols = Columns.TABLE.stream().map(c -> col(c)).toArray(Column[]::new);
        Row r = table.agg(count(lit(1)), sum(xxhash64(cols).cast("decimal(38,0)"))).first();
        return new Summary(r.getLong(0), String.valueOf(r.get(1)));
    }

    private void materialize(Configuration conf, SparkSession spark, Dataset<Row> df, String path) {
        if (!listing(conf, path).files().isEmpty()) {
            return; // an earlier run of the same workload already wrote it
        }
        df.write().mode(SaveMode.Overwrite).parquet(path);
    }

    private static ObjectStore.Listing listing(Configuration conf, String path) {
        ObjectStore.Listing l = ObjectStore.list(conf, path);
        Map<String, ObjectStore.Entry> data = new LinkedHashMap<>();
        l.files().forEach((k, v) -> {
            if (k.endsWith(".parquet")) {
                data.put(k, v);
            }
        });
        return new ObjectStore.Listing(data);
    }

    /** Starts every run from an empty table location, so leftovers of an earlier run cannot be counted. */
    private static void deleteTable(Configuration conf, String location) {
        try {
            Path p = new Path(location);
            p.getFileSystem(conf).delete(p, true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static long ms(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000L;
    }

    private void append(Map<String, ?> record) {
        try {
            if (cfg.results().getParent() != null) {
                Files.createDirectories(cfg.results().getParent());
            }
            Files.writeString(cfg.results(), Json.object(record) + "\n", StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
