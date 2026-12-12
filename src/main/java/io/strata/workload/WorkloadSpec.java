package io.strata.workload;

import java.util.Locale;

/**
 * A fully seeded description of a workload: an initial load followed by batches that
 * each upsert, insert and delete a fixed share of the table.
 *
 * <p>Two runs with equal specs replay exactly the same batches, so a difference in the
 * result is a difference in the table format and not in the data.
 */
public record WorkloadSpec(
        long initialRows,
        int batches,
        double updatePct,
        double insertPct,
        double deletePct,
        KeyDistribution keys,
        long seed) {

    public WorkloadSpec {
        if (initialRows <= 0 || batches < 0) {
            throw new IllegalArgumentException("initialRows must be > 0 and batches >= 0");
        }
        if (updatePct < 0 || insertPct < 0 || deletePct < 0 || updatePct + deletePct > 100) {
            throw new IllegalArgumentException("percentages out of range");
        }
    }

    /** Highest id (exclusive) present after the given batch has been applied. 0 is the initial load. */
    public long maxIdAfter(int batch) {
        long max = initialRows;
        for (int b = 1; b <= batch; b++) {
            max += insertCount(max);
        }
        return max;
    }

    /** Number of new keys a batch adds when the table's id space is currently {@code maxId}. */
    public long insertCount(long maxId) {
        return Math.round(maxId * insertPct / 100.0);
    }

    /** Short stable name used to share generated batches between runs of the same workload. */
    public String id() {
        return String.format(Locale.ROOT, "n%d-b%d-u%s-i%s-d%s-%s-s%d",
                initialRows, batches, fmt(updatePct), fmt(insertPct), fmt(deletePct),
                keys.name().toLowerCase(Locale.ROOT), seed);
    }

    private static String fmt(double d) {
        return String.format(Locale.ROOT, "%.2f", d).replace('.', 'p');
    }
}
