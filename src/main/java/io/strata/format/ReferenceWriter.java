package io.strata.format;

import static org.apache.spark.sql.functions.col;

import io.strata.Sessions;
import io.strata.workload.Columns;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

/**
 * Not a table format: plain Parquet, rewritten in full by every batch. It is the obviously correct
 * answer to "what should the table contain", which every real format is checked against.
 */
public final class ReferenceWriter implements TableFormatWriter {
    private final String location;
    private int version = 0;

    public ReferenceWriter(String location) {
        this.location = location;
    }

    @Override
    public String name() {
        return "reference";
    }

    @Override
    public Sessions.Family family() {
        return Sessions.Family.PLAIN;
    }

    @Override
    public String location() {
        return location;
    }

    private String dir(int v) {
        return location + "/state-" + v;
    }

    @Override
    public void bootstrap(SparkSession spark, Dataset<Row> initial) {
        version = 0;
        initial.write().mode(SaveMode.Overwrite).parquet(dir(0));
    }

    @Override
    public void apply(SparkSession spark, Dataset<Row> batch, int batchNo) {
        Dataset<Row> state = spark.read().parquet(dir(version));
        Dataset<Row> touched = batch.select(col(Columns.KEY).alias("k"));
        Dataset<Row> kept = state.join(touched, state.col(Columns.KEY).equalTo(touched.col("k")), "left_anti");
        Dataset<Row> upserts = batch.filter(col(Columns.OP).equalTo("U")).drop(Columns.OP);
        kept.unionByName(upserts).write().mode(SaveMode.Overwrite).parquet(dir(version + 1));
        version++;
    }

    @Override
    public Dataset<Row> read(SparkSession spark) {
        return spark.read().parquet(dir(version));
    }
}
