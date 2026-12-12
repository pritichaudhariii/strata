package io.strata;

import io.strata.format.FormatOptions;
import io.strata.format.Formats;
import io.strata.runner.Experiment;
import io.strata.runner.RunConfig;
import io.strata.workload.KeyDistribution;
import io.strata.workload.WorkloadSpec;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

/**
 * {@code strata run --format hudi-mor-rli --rows 2000000 --batches 10 --keys uuid ...}
 *
 * <p>Submit with spark-submit (or run from the container image); one format per run.
 */
public final class Main {

    private Main() {}

    public static void main(String[] args) {
        if (args.length == 0 || args[0].equals("help") || args[0].equals("--help")) {
            usage();
            return;
        }
        Map<String, String> a = parse(args);
        switch (args[0]) {
            case "run" -> run(a);
            case "formats" -> Formats.NAMES.forEach(System.out::println);
            default -> {
                usage();
                System.exit(2);
            }
        }
    }

    private static void run(Map<String, String> a) {
        String format = require(a, "format");
        WorkloadSpec spec = new WorkloadSpec(
                Long.parseLong(a.getOrDefault("rows", "1000000")),
                Integer.parseInt(a.getOrDefault("batches", "5")),
                Double.parseDouble(a.getOrDefault("update-pct", "5")),
                Double.parseDouble(a.getOrDefault("insert-pct", "2")),
                Double.parseDouble(a.getOrDefault("delete-pct", "0.5")),
                KeyDistribution.parse(a.getOrDefault("keys", "uuid")),
                Long.parseLong(a.getOrDefault("seed", "42")),
                Double.parseDouble(a.getOrDefault("hot", "1.0")));
        FormatOptions opts = new FormatOptions(
                Integer.parseInt(a.getOrDefault("target-file-mb", "32")),
                Integer.parseInt(a.getOrDefault("compact-every", "0")));
        RunConfig cfg = new RunConfig(
                format,
                spec,
                a.getOrDefault("root", "file:///tmp/strata"),
                Path.of(a.getOrDefault("results", "results/run.jsonl")),
                Integer.parseInt(a.getOrDefault("probe-every", "0")),
                opts,
                a.getOrDefault("label", "adhoc"),
                false);
        Experiment.Summary s = new Experiment(cfg).run();
        System.out.println("rows=" + s.rows() + " checksum=" + s.checksum());
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> m = new HashMap<>();
        for (int i = 1; i < args.length; i++) {
            if (args[i].startsWith("--")) {
                String k = args[i].substring(2);
                if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                    m.put(k, args[++i]);
                } else {
                    m.put(k, "true");
                }
            }
        }
        return m;
    }

    private static String require(Map<String, String> a, String k) {
        String v = a.get(k);
        if (v == null) {
            throw new IllegalArgumentException("missing --" + k);
        }
        return v;
    }

    private static void usage() {
        System.out.println("""
                strata: upsert benchmark for Apache Hudi, Apache Iceberg and Delta Lake

                  run --format <name> [--rows N] [--batches B] [--update-pct P] [--insert-pct P]
                      [--delete-pct P] [--hot SHARE] [--keys uuid|ordered] [--seed S] [--root URI]
                      [--results FILE] [--probe-every K] [--target-file-mb MB]
                      [--compact-every N] [--label NAME]
                  formats        list the format names
                """);
    }
}
