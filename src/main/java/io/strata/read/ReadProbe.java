package io.strata.read;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;

import io.strata.workload.Columns;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * The same three queries against every table, run through Spark SQL: a point lookup by key, a
 * selective scan, and an aggregate over everything. Each is run once to warm up and then timed.
 */
public final class ReadProbe {
    private static final int TIMED_RUNS = 3;

    private final List<String> lookupKeys;

    public ReadProbe(List<String> lookupKeys) {
        this.lookupKeys = lookupKeys;
    }

    /** Median milliseconds per query name. */
    public Map<String, Double> run(Dataset<Row> table) {
        Map<String, Double> out = new LinkedHashMap<>();
        out.put("point_lookup_ms", median(() -> table.filter(col(Columns.KEY).isin(lookupKeys.toArray())).count()));
        out.put("selective_scan_ms", median(() -> table
                .filter(col(Columns.CUSTOMER).between(lit(1_000L), lit(6_000L)))
                .agg(count(lit(1)), sum(Columns.AMOUNT)).collectAsList().size()));
        out.put("aggregate_ms", median(() -> table.groupBy(Columns.REGION)
                .agg(count(lit(1)), sum(Columns.AMOUNT)).collectAsList().size()));
        return out;
    }

    private static double median(java.util.function.Supplier<Object> query) {
        query.get(); // warm up: plan caches, file listing, JIT
        List<Double> ms = new ArrayList<>();
        for (int i = 0; i < TIMED_RUNS; i++) {
            long t0 = System.nanoTime();
            query.get();
            ms.add((System.nanoTime() - t0) / 1e6);
        }
        ms.sort(Double::compare);
        return ms.get(ms.size() / 2);
    }
}
