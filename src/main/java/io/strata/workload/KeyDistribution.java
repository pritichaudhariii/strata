package io.strata.workload;

/** How record keys are laid out over time. */
public enum KeyDistribution {
    /** Random 36-character keys. Every file ends up holding keys from the whole key space. */
    UUID,
    /** Zero-padded, increasing keys. A file holds a narrow key range. */
    ORDERED;

    public static KeyDistribution parse(String s) {
        return switch (s.toLowerCase()) {
            case "uuid", "random" -> UUID;
            case "ordered", "time", "time-ordered" -> ORDERED;
            default -> throw new IllegalArgumentException("unknown key distribution: " + s);
        };
    }
}
