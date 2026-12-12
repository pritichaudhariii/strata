package io.strata.metrics;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;

/**
 * Lists everything under a table's prefix. Comparing two listings says exactly which files a
 * batch wrote, which is what write amplification is made from. Objects are immutable, so a file is
 * "written" when its name is new or its size or timestamp changed.
 */
public final class ObjectStore {

    /** One object. */
    public record Entry(long length, long modified) {}

    /** A listing of a prefix at one moment. */
    public record Listing(Map<String, Entry> files) {

        /** Files in {@code this} that were not in {@code before}, or that changed. */
        public Map<String, Entry> writtenSince(Listing before) {
            Map<String, Entry> out = new HashMap<>();
            for (var e : files.entrySet()) {
                Entry old = before.files.get(e.getKey());
                if (old == null || old.length != e.getValue().length || old.modified != e.getValue().modified) {
                    out.put(e.getKey(), e.getValue());
                }
            }
            return out;
        }
    }

    private ObjectStore() {}

    public static Listing list(Configuration conf, String prefix) {
        Map<String, Entry> out = new HashMap<>();
        try {
            Path p = new Path(prefix);
            FileSystem fs = p.getFileSystem(conf);
            if (!fs.exists(p)) {
                return new Listing(out);
            }
            RemoteIterator<LocatedFileStatus> it = fs.listFiles(p, true);
            while (it.hasNext()) {
                LocatedFileStatus s = it.next();
                String path = s.getPath().toString();
                if (path.endsWith(".crc")) {
                    continue; // checksum sidecars of the local file system, not part of any table
                }
                out.put(path, new Entry(s.getLen(), s.getModificationTime()));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new Listing(out);
    }

    /** True for files that hold rows (base files, log files, delete files), false for metadata. */
    public static boolean isData(String path) {
        return !(path.contains("/.hoodie/") || path.contains("/metadata/") || path.contains("/_delta_log/")
                || path.endsWith("/version-hint.text"));
    }

    public static long dataBytes(Map<String, Entry> files) {
        return files.entrySet().stream().filter(e -> isData(e.getKey())).mapToLong(e -> e.getValue().length).sum();
    }

    public static long metadataBytes(Map<String, Entry> files) {
        return files.entrySet().stream().filter(e -> !isData(e.getKey())).mapToLong(e -> e.getValue().length).sum();
    }

    public static long dataFiles(Map<String, Entry> files) {
        return files.keySet().stream().filter(ObjectStore::isData).count();
    }

    public static long bytes(Map<String, Entry> files) {
        return files.values().stream().mapToLong(Entry::length).sum();
    }
}
