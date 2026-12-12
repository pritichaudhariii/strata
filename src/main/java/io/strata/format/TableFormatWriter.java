package io.strata.format;

import io.strata.Sessions;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * One table format behind one interface. The harness drives every format through exactly
 * these calls, so the comparison cannot depend on how a format happens to be invoked.
 */
public interface TableFormatWriter {

    /** The name used on the command line and in results, for example {@code hudi-mor-rli}. */
    String name();

    /** Which Spark extensions this format needs. */
    Sessions.Family family();

    /** Where the table lives; the harness lists this prefix to count the bytes a batch wrote. */
    String location();

    /** Writes the initial load into a new table. */
    void bootstrap(SparkSession spark, Dataset<Row> initial);

    /**
     * Applies one batch. Rows with {@code op = 'U'} are upserts (update or insert by key) and rows
     * with {@code op = 'D'} are deletes.
     */
    void apply(SparkSession spark, Dataset<Row> batch, int batchNo);

    /** Housekeeping the format needs between batches: compaction, optimize, and so on. Timed separately. */
    default void maintain(SparkSession spark, int batchNo) {}

    /** True when {@link #maintain} does work after this batch. */
    default boolean maintenanceDue(int batchNo) {
        return false;
    }

    /** How many data files a query reads right now. */
    default long liveFiles(SparkSession spark) {
        return read(spark).inputFiles().length;
    }

    /** The table as a query would see it, restricted to the table's columns. */
    Dataset<Row> read(SparkSession spark);

    /** Named views to probe. Most formats have one; Hudi Merge-on-Read has a snapshot and a read-optimized view. */
    default Map<String, Dataset<Row>> views(SparkSession spark) {
        return Map.of("snapshot", read(spark));
    }
}
