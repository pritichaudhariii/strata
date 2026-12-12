package io.strata.format;

import java.util.List;

/** Builds a writer from its command-line name. */
public final class Formats {

    public static final List<String> NAMES = List.of(
            "reference",
            "hudi-cow-bloom", "hudi-cow-rli", "hudi-cow-bucket", "hudi-cow-simple",
            "hudi-mor-bloom", "hudi-mor-rli", "hudi-mor-bucket", "hudi-mor-simple",
            "iceberg-cow", "iceberg-mor",
            "delta", "delta-dv");

    private Formats() {}

    public static TableFormatWriter create(String name, String root, FormatOptions opts) {
        String loc = root.replaceAll("/+$", "") + "/tables/" + name;
        return switch (name) {
            case "reference" -> new ReferenceWriter(loc);
            case "iceberg-cow" -> new IcebergWriter(name, false, loc, opts);
            case "iceberg-mor" -> new IcebergWriter(name, true, loc, opts);
            case "delta" -> new DeltaWriter(name, false, loc, opts);
            case "delta-dv" -> new DeltaWriter(name, true, loc, opts);
            default -> {
                if (name.startsWith("hudi-")) {
                    String[] p = name.split("-");
                    if (p.length == 3 && (p[1].equals("cow") || p[1].equals("mor"))) {
                        HudiWriter.Index idx = switch (p[2]) {
                            case "bloom" -> HudiWriter.Index.BLOOM;
                            case "rli" -> HudiWriter.Index.RLI;
                            case "bucket" -> HudiWriter.Index.BUCKET;
                            case "simple" -> HudiWriter.Index.SIMPLE;
                            default -> throw new IllegalArgumentException("unknown Hudi index in " + name);
                        };
                        yield new HudiWriter(name, p[1].equals("mor"), idx, loc, opts);
                    }
                }
                throw new IllegalArgumentException("unknown format: " + name + " (known: " + NAMES + ")");
            }
        };
    }
}
