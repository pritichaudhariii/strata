package io.strata.format;

/** Knobs that apply to every format. */
public record FormatOptions(int targetFileMb, int compactEvery) {
    public static FormatOptions defaults() {
        return new FormatOptions(32, 0);
    }

    public long targetFileBytes() {
        return targetFileMb * 1024L * 1024L;
    }
}
