package io.strata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.strata.format.FormatOptions;
import io.strata.runner.Experiment;
import io.strata.runner.RunConfig;
import io.strata.workload.KeyDistribution;
import io.strata.workload.WorkloadSpec;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * The correctness gate: after the same inserts, updates and deletes, every format must hold
 * exactly the table that plain Parquet rewritten in full holds. Speed numbers mean nothing if a
 * format lost or kept a row.
 */
class FormatsAgreeTest {

    private static final Map<String, Experiment.Summary> REFERENCE = new ConcurrentHashMap<>();

    @TempDir
    static Path tmp;

    @BeforeAll
    static void quietLogs() {
        System.setProperty("STRATA_LOG_LEVEL", "ERROR");
    }

    private static WorkloadSpec spec(KeyDistribution keys) {
        return new WorkloadSpec(4_000, 3, 10, 5, 3, keys, 7);
    }

    private static Experiment.Summary run(String format, KeyDistribution keys) {
        Path results = tmp.resolve("results-" + format + "-" + keys + ".jsonl");
        RunConfig cfg = new RunConfig(format, spec(keys), tmp.toUri() + "root-" + keys, results, 0,
                new FormatOptions(1, 0), "test", false);
        Experiment.Summary s = new Experiment(cfg).run();
        assertTrue(Files.exists(results), "results file written");
        return s;
    }

    @ParameterizedTest(name = "{0} with {1} keys matches the reference")
    @CsvSource({
        "hudi-cow-bloom, UUID",
        "hudi-cow-rli, UUID",
        "hudi-mor-bloom, UUID",
        "hudi-mor-rli, UUID",
        "hudi-mor-rli, ORDERED",
        "hudi-mor-bucket, UUID",
        "iceberg-cow, UUID",
        "iceberg-mor, UUID",
        "iceberg-mor, ORDERED",
        "delta, UUID",
        "delta-dv, UUID"
    })
    void agreesWithReference(String format, KeyDistribution keys) {
        Experiment.Summary expected = REFERENCE.computeIfAbsent(keys.name(), k -> run("reference", keys));
        Experiment.Summary actual = run(format, keys);
        assertEquals(expected.rows(), actual.rows(), "row count");
        assertEquals(expected.checksum(), actual.checksum(), "content checksum");
    }
}
