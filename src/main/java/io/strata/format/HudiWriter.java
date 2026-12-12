package io.strata.format;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;

import io.strata.Sessions;
import io.strata.workload.Columns;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

/**
 * Apache Hudi, as Copy-on-Write or Merge-on-Read, with the index chosen explicitly.
 *
 * <p>The table is not partitioned, which is the case the Bloom index handles worst: every
 * incoming key has to be checked against every file.
 */
public final class HudiWriter implements TableFormatWriter {

    /** The index Hudi uses to find the file group a key already lives in. */
    public enum Index {
        BLOOM("BLOOM"),
        SIMPLE("SIMPLE"),
        BUCKET("BUCKET"),
        /** The record-level index, kept in the metadata table. */
        RLI("RECORD_INDEX");

        final String hudiName;

        Index(String hudiName) {
            this.hudiName = hudiName;
        }
    }

    private final String name;
    private final boolean mor;
    private final Index index;
    private final String location;
    private final FormatOptions opts;

    public HudiWriter(String name, boolean mor, Index index, String location, FormatOptions opts) {
        this.name = name;
        this.mor = mor;
        this.index = index;
        this.location = location;
        this.opts = opts;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public Sessions.Family family() {
        return Sessions.Family.HUDI;
    }

    @Override
    public String location() {
        return location;
    }

    Map<String, String> options(String operation) {
        long max = opts.targetFileBytes();
        Map<String, String> o = new LinkedHashMap<>();
        o.put("hoodie.table.name", "orders");
        o.put("hoodie.datasource.write.recordkey.field", Columns.KEY);
        o.put("hoodie.datasource.write.precombine.field", Columns.VERSION);
        o.put("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.NonpartitionedKeyGenerator");
        o.put("hoodie.datasource.write.table.type", mor ? "MERGE_ON_READ" : "COPY_ON_WRITE");
        o.put("hoodie.datasource.write.operation", operation);
        // Arrival order, not sorted: a sorted bulk insert would give every file a tight key range
        // and hide exactly the effect this benchmark exists to show.
        o.put("hoodie.bulkinsert.sort.mode", "NONE");
        o.put("hoodie.index.type", index.hudiName);
        o.put("hoodie.metadata.enable", "true");
        o.put("hoodie.metadata.record.index.enable", String.valueOf(index == Index.RLI));
        o.put("hoodie.bloom.index.use.metadata", "false");
        o.put("hoodie.parquet.max.file.size", String.valueOf(max));
        o.put("hoodie.parquet.small.file.limit", String.valueOf((long) (max * 0.6)));
        o.put("hoodie.clean.commits.retained", "3");
        o.put("hoodie.metadata.index.partition.stats.enable", "false");
        o.put("hoodie.compact.inline", "false");
        o.put("hoodie.datasource.compaction.async.enable", "false");
        String p = System.getenv().getOrDefault("STRATA_PARALLELISM", "16");
        o.put("hoodie.upsert.shuffle.parallelism", p);
        o.put("hoodie.insert.shuffle.parallelism", p);
        o.put("hoodie.bulkinsert.shuffle.parallelism", p);
        o.put("hoodie.bloom.index.parallelism", p);
        o.put("hoodie.delete.shuffle.parallelism", p);
        if (index == Index.BUCKET) {
            o.put("hoodie.bucket.index.num.buckets", System.getenv().getOrDefault("STRATA_BUCKETS", "64"));
            o.put("hoodie.index.bucket.engine", "SIMPLE");
        }
        return o;
    }

    @Override
    public void bootstrap(SparkSession spark, Dataset<Row> initial) {
        initial.withColumn("_hoodie_is_deleted", lit(false))
                .write()
                .format("hudi")
                .options(options("bulk_insert"))
                .mode(SaveMode.Overwrite)
                .save(location);
    }

    @Override
    public void apply(SparkSession spark, Dataset<Row> batch, int batchNo) {
        // One commit per batch: deletes travel as upserts carrying Hudi's delete marker.
        batch.withColumn("_hoodie_is_deleted", col(Columns.OP).equalTo("D"))
                .drop(Columns.OP)
                .write()
                .format("hudi")
                .options(options("upsert"))
                .mode(SaveMode.Append)
                .save(location);
    }

    @Override
    public boolean maintenanceDue(int batchNo) {
        return mor && opts.compactEvery() > 0 && batchNo % opts.compactEvery() == 0;
    }

    @Override
    public void maintain(SparkSession spark, int batchNo) {
        if (maintenanceDue(batchNo)) {
            spark.sql("call run_compaction(op => 'scheduleandexecute', path => '" + location + "')").collect();
        }
    }

    @Override
    public Dataset<Row> read(SparkSession spark) {
        return spark.read().format("hudi").load(location).select(cols());
    }

    @Override
    public Map<String, Dataset<Row>> views(SparkSession spark) {
        Map<String, Dataset<Row>> v = new LinkedHashMap<>();
        v.put("snapshot", read(spark));
        if (mor) {
            v.put("read_optimized",
                    spark.read().format("hudi").option("hoodie.datasource.query.type", "read_optimized")
                            .load(location).select(cols()));
        }
        return v;
    }

    private static org.apache.spark.sql.Column[] cols() {
        List<String> c = Columns.TABLE;
        return c.stream().map(org.apache.spark.sql.functions::col).toArray(org.apache.spark.sql.Column[]::new);
    }
}
