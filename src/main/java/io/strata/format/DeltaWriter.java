package io.strata.format;

import static org.apache.spark.sql.functions.col;

import io.delta.tables.DeltaTable;
import io.strata.Sessions;
import io.strata.workload.Columns;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

/** Delta Lake, with MERGE and optional deletion vectors. */
public final class DeltaWriter implements TableFormatWriter {
    private final String name;
    private final boolean deletionVectors;
    private final String location;
    private final FormatOptions opts;

    public DeltaWriter(String name, boolean deletionVectors, String location, FormatOptions opts) {
        this.name = name;
        this.deletionVectors = deletionVectors;
        this.location = location;
        this.opts = opts;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public Sessions.Family family() {
        return Sessions.Family.DELTA;
    }

    @Override
    public String location() {
        return location;
    }

    @Override
    public void bootstrap(SparkSession spark, Dataset<Row> initial) {
        spark.conf().set("spark.databricks.delta.properties.defaults.enableDeletionVectors", deletionVectors);
        // Size the files like the other formats: Delta writes one file per task, so repartition.
        int files = Math.max(1, (int) Math.ceil(estimatedBytes(initial) / (double) opts.targetFileBytes()));
        initial.repartition(files).write().format("delta").mode(SaveMode.Overwrite).save(location);
    }

    private static long estimatedBytes(Dataset<Row> df) {
        // about 115 bytes of Parquet per row for this schema
        return df.count() * 115L;
    }

    @Override
    public void apply(SparkSession spark, Dataset<Row> batch, int batchNo) {
        Map<String, String> set = new LinkedHashMap<>();
        Map<String, String> ins = new LinkedHashMap<>();
        for (String c : Columns.TABLE) {
            ins.put(c, "s." + c);
            if (!c.equals(Columns.KEY)) {
                set.put(c, "s." + c);
            }
        }
        DeltaTable.forPath(spark, location)
                .as("t")
                .merge(batch.as("s"), "t." + Columns.KEY + " = s." + Columns.KEY)
                .whenMatched("s.op = 'D'")
                .delete()
                .whenMatched()
                .updateExpr(set)
                .whenNotMatched("s.op = 'U'")
                .insertExpr(ins)
                .execute();
    }

    @Override
    public boolean maintenanceDue(int batchNo) {
        return opts.compactEvery() > 0 && batchNo % opts.compactEvery() == 0;
    }

    @Override
    public void maintain(SparkSession spark, int batchNo) {
        if (maintenanceDue(batchNo)) {
            DeltaTable.forPath(spark, location).optimize().executeCompaction();
        }
    }

    @Override
    public Dataset<Row> read(SparkSession spark) {
        return spark.read().format("delta").load(location)
                .select(Columns.TABLE.stream().map(c -> col(c)).toArray(org.apache.spark.sql.Column[]::new));
    }
}
