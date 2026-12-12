package io.strata.format;

import static org.apache.spark.sql.functions.col;

import io.strata.Sessions;
import io.strata.workload.Columns;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/** Apache Iceberg (format version 2), with MERGE INTO as either copy-on-write or merge-on-read. */
public final class IcebergWriter implements TableFormatWriter {
    private static final String TABLE = "ice.db.orders";

    private final String name;
    private final boolean mergeOnRead;
    private final String location;
    private final FormatOptions opts;

    public IcebergWriter(String name, boolean mergeOnRead, String location, FormatOptions opts) {
        this.name = name;
        this.mergeOnRead = mergeOnRead;
        this.location = location;
        this.opts = opts;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public Sessions.Family family() {
        return Sessions.Family.ICEBERG;
    }

    @Override
    public String location() {
        return location;
    }

    @Override
    public void bootstrap(SparkSession spark, Dataset<Row> initial) {
        spark.sql("CREATE NAMESPACE IF NOT EXISTS ice.db");
        spark.sql("DROP TABLE IF EXISTS " + TABLE);
        String mode = mergeOnRead ? "merge-on-read" : "copy-on-write";
        initial.createOrReplaceTempView("strata_initial");
        spark.sql("CREATE TABLE " + TABLE + " USING iceberg TBLPROPERTIES ("
                + "'format-version'='2', 'write.format.default'='parquet', "
                + "'write.target-file-size-bytes'='" + opts.targetFileBytes() + "', "
                + "'write.update.mode'='" + mode + "', 'write.delete.mode'='" + mode + "', "
                + "'write.merge.mode'='" + mode + "') AS SELECT * FROM strata_initial");
    }

    @Override
    public void apply(SparkSession spark, Dataset<Row> batch, int batchNo) {
        batch.createOrReplaceTempView("strata_batch");
        String set = Columns.TABLE.stream().filter(c -> !c.equals(Columns.KEY))
                .map(c -> "t." + c + " = s." + c).collect(Collectors.joining(", "));
        String cols = String.join(", ", Columns.TABLE);
        String vals = Columns.TABLE.stream().map(c -> "s." + c).collect(Collectors.joining(", "));
        spark.sql("MERGE INTO " + TABLE + " t USING strata_batch s ON t." + Columns.KEY + " = s." + Columns.KEY
                + " WHEN MATCHED AND s.op = 'D' THEN DELETE"
                + " WHEN MATCHED THEN UPDATE SET " + set
                + " WHEN NOT MATCHED AND s.op = 'U' THEN INSERT (" + cols + ") VALUES (" + vals + ")");
    }

    @Override
    public boolean maintenanceDue(int batchNo) {
        return opts.compactEvery() > 0 && batchNo % opts.compactEvery() == 0;
    }

    @Override
    public void maintain(SparkSession spark, int batchNo) {
        if (maintenanceDue(batchNo)) {
            spark.sql("CALL ice.system.rewrite_data_files(table => 'db.orders', options => map("
                    + "'delete-file-threshold','1','target-file-size-bytes','" + opts.targetFileBytes() + "'))")
                    .collect();
        }
    }

    @Override
    public long liveFiles(SparkSession spark) {
        return spark.sql("SELECT count(*) FROM " + TABLE + ".files").first().getLong(0);
    }

    @Override
    public Dataset<Row> read(SparkSession spark) {
        return spark.table(TABLE).select(Columns.TABLE.stream().map(c -> col(c)).toArray(org.apache.spark.sql.Column[]::new));
    }
}
