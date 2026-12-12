package io.strata.runner;

import io.strata.format.FormatOptions;
import io.strata.workload.WorkloadSpec;
import java.nio.file.Path;

/** Everything one benchmark run needs. */
public record RunConfig(
        String format,
        WorkloadSpec spec,
        String root,
        Path results,
        int probeEvery,
        FormatOptions options,
        String label,
        boolean cleanup) {}
