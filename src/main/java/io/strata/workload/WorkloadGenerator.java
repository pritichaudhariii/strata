package io.strata.workload;

import static org.apache.spark.sql.functions.abs;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.element_at;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.lpad;
import static org.apache.spark.sql.functions.md5;
import static org.apache.spark.sql.functions.pmod;
import static org.apache.spark.sql.functions.round;
import static org.apache.spark.sql.functions.sha1;
import static org.apache.spark.sql.functions.substring;
import static org.apache.spark.sql.functions.xxhash64;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Generates the initial table and each batch as pure functions of (seed, id, version).
 * Nothing is sampled with a stateful random generator, so every format sees the same rows.
 */
public final class WorkloadGenerator {
    private static final int BUCKETS = 10_000;

    private final SparkSession spark;
    private final WorkloadSpec spec;

    public WorkloadGenerator(SparkSession spark, WorkloadSpec spec) {
        this.spark = spark;
        this.spec = spec;
    }

    /** All rows of the initial load, at version 0. */
    public Dataset<Row> initial() {
        return rows(spark.range(0, spec.initialRows()).toDF("id"), 0);
    }

    /**
     * Batch {@code b} (1-based): upserts of existing keys, inserts of new keys and deletes of
     * existing keys. No key appears twice in one batch. The {@code op} column says what to do.
     */
    public Dataset<Row> batch(int b) {
        long maxBefore = spec.maxIdAfter(b - 1);
        long maxAfter = spec.maxIdAfter(b);
        // updates and deletes are drawn from the newest `hot` share of the ids; the percentages stay
        // percentages of the whole table, so the number of changed rows does not depend on `hot`
        long hotStart = Math.round(maxBefore * (1.0 - spec.hot()));
        int updBuckets = (int) Math.round(spec.updatePct() * BUCKETS / (100.0 * spec.hot()));
        int delBuckets = (int) Math.round(spec.deletePct() * BUCKETS / (100.0 * spec.hot()));

        Column bucket = pmod(abs(xxhash64(col("id"), lit(spec.seed() * 1_000L + b))), lit(BUCKETS));
        Dataset<Row> existing = spark.range(hotStart, maxBefore).toDF("id").withColumn("bucket", bucket);

        Dataset<Row> upserts = rows(existing.filter(col("bucket").lt(updBuckets)).drop("bucket"), b)
                .withColumn(Columns.OP, lit("U"));
        Dataset<Row> deletes = rows(
                        existing.filter(col("bucket").geq(updBuckets).and(col("bucket").lt(updBuckets + delBuckets)))
                                .drop("bucket"),
                        b)
                .withColumn(Columns.OP, lit("D"));
        Dataset<Row> inserts = rows(spark.range(maxBefore, maxAfter).toDF("id"), b)
                .withColumn(Columns.OP, lit("U"));

        return upserts.unionByName(inserts).unionByName(deletes);
    }

    /** Keys of {@code n} ids spread evenly over the initial load, for point-lookup probes. */
    public java.util.List<String> sampleKeys(int n) {
        long step = Math.max(1, spec.initialRows() / n);
        Dataset<Row> ids = spark.range(0, n).toDF("id").withColumn("id", col("id").multiply(step));
        return rows(ids, 0).select(Columns.KEY).as(org.apache.spark.sql.Encoders.STRING()).collectAsList();
    }

    /** Builds the table's columns for the given ids at the given version. */
    private Dataset<Row> rows(Dataset<Row> ids, int version) {
        Column id = col("id");
        Column v = lit(version);
        Column h = xxhash64(id, v, lit(spec.seed()));
        Column key = switch (spec.keys()) {
            case ORDERED -> concat(lit("ord-"), lpad(id.cast("string"), 14, "0"));
            case UUID -> uuidKey(id);
        };
        return ids.select(
                key.alias(Columns.KEY),
                pmod(abs(xxhash64(id, lit("customer"), lit(spec.seed()))), lit(1_000_000L)).alias(Columns.CUSTOMER),
                concat(lit("r"), lpad(pmod(abs(xxhash64(id, lit("region"))), lit(20)).cast("string"), 2, "0"))
                        .alias(Columns.REGION),
                element_at(array(lit("NEW"), lit("PAID"), lit("PACKED"), lit("SHIPPED"), lit("DELIVERED")),
                                pmod(abs(h), lit(5)).plus(1).cast("int"))
                        .alias(Columns.STATUS),
                round(pmod(abs(h), lit(1_000_000L)).divide(100.0), 2).alias(Columns.AMOUNT),
                v.alias(Columns.VERSION),
                concat(substring(md5(concat(id.cast("string"), v.cast("string"))), 1, 32),
                                substring(sha1(concat(v.cast("string"), id.cast("string"))), 1, 16))
                        .alias(Columns.NOTE));
    }

    /** 36 hex characters shaped like a UUID, derived from the id so it is the same in every run. */
    private Column uuidKey(Column id) {
        Column m = md5(concat(lit("k" + spec.seed() + ":"), id.cast("string")));
        return concat(
                substring(m, 1, 8), lit("-"),
                substring(m, 9, 4), lit("-"),
                substring(m, 13, 4), lit("-"),
                substring(m, 17, 4), lit("-"),
                substring(m, 21, 12));
    }
}
