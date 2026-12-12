package io.strata;

import java.util.Locale;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.SparkSession;

/** Builds the Spark session for one table-format family. */
public final class Sessions {

    /** Each format brings its own SQL extensions, so one run uses one family. */
    public enum Family {
        PLAIN,
        HUDI,
        ICEBERG,
        DELTA
    }

    private Sessions() {}

    public static SparkSession build(Family family, String app, String root) {
        SparkConf probe = new SparkConf();
        SparkSession.Builder b = SparkSession.builder().appName("strata-" + app);
        if (!probe.contains("spark.master")) {
            b.master(env("STRATA_MASTER", "local[6]"));
        }
        int parallelism = Integer.parseInt(env("STRATA_PARALLELISM", "16"));
        b.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .config("spark.sql.shuffle.partitions", parallelism)
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.ui.enabled", env("STRATA_UI", "false"))
                .config("spark.sql.parquet.compression.codec", "snappy");

        String endpoint = System.getenv("STRATA_S3_ENDPOINT");
        if (endpoint != null && !endpoint.isBlank()) {
            b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
                    .config("spark.hadoop.fs.s3a.access.key", env("STRATA_S3_ACCESS_KEY", "strata"))
                    .config("spark.hadoop.fs.s3a.secret.key", env("STRATA_S3_SECRET_KEY", "stratastrata"))
                    .config("spark.hadoop.fs.s3a.path.style.access", "true")
                    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
                    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
                    .config("spark.hadoop.fs.s3a.fast.upload", "true")
                    .config("spark.hadoop.fs.s3a.connection.maximum", "64");
        }

        switch (family) {
            case HUDI -> b.config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
                    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
                    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar");
            case ICEBERG -> b.config("spark.sql.extensions",
                            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                    .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
                    .config("spark.sql.catalog.ice.type", "hadoop")
                    .config("spark.sql.catalog.ice.warehouse", root.replaceAll("/+$", ""));
            case DELTA -> b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                    .config("spark.databricks.delta.retentionDurationCheck.enabled", "false");
            case PLAIN -> {}
        }
        SparkSession spark = b.getOrCreate();
        spark.sparkContext().setLogLevel(env("STRATA_LOG_LEVEL", "WARN").toUpperCase(Locale.ROOT));
        return spark;
    }

    static String env(String name, String dflt) {
        String v = System.getProperty(name, System.getenv(name));
        return v == null || v.isBlank() ? dflt : v;
    }
}
