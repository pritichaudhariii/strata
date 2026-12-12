package io.strata;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.strata.format.FormatOptions;
import io.strata.runner.Experiment;
import io.strata.runner.RunConfig;
import io.strata.workload.KeyDistribution;
import io.strata.workload.WorkloadSpec;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Runs one format named by -Dstrata.format against the reference; for debugging one writer. */
class OneFormatTest {
    @TempDir
    Path tmp;

    @Test
    void oneFormatAgrees() {
        String format = System.getProperty("strata.format", "hudi-cow-rli");
        WorkloadSpec spec = new WorkloadSpec(4_000, 3, 10, 5, 3, KeyDistribution.UUID, 7);
        Experiment.Summary ref = new Experiment(new RunConfig("reference", spec, tmp.toUri() + "ref",
                tmp.resolve("ref.jsonl"), 0, new FormatOptions(1, 0), "t", false)).run();
        Experiment.Summary act = new Experiment(new RunConfig(format, spec, tmp.toUri() + "act",
                tmp.resolve("act.jsonl"), 0, new FormatOptions(1, 0), "t", false)).run();
        assertEquals(ref.rows(), act.rows());
        assertEquals(ref.checksum(), act.checksum());
    }
}
