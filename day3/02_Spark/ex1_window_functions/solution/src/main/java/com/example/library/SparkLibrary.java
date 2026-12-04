package com.example.library;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Shared code of both examples: start Spark and read from PostgreSQL over JDBC.
 * <p>
 * Settings come from environment variables. The defaults match the local workshop
 * container in docker-compose.yml (user/password "library" is not a real secret).
 */
public final class SparkLibrary {

    static final String DB_URL = env("DB_URL", "jdbc:postgresql://localhost:5432/library");
    static final String DB_USER = env("DB_USER", "library");
    static final String DB_PASSWORD = env("DB_PASSWORD", "library");
    /** local[*] = Spark driver and executors in this one JVM, one task thread per CPU core. */
    static final String SPARK_MASTER = env("SPARK_MASTER", "local[*]");

    private SparkLibrary() {
    }

    /** Starts (or reuses) the Spark session. Close it at the end (try-with-resources). */
    public static SparkSession start(String appName) {
        return SparkSession.builder()
                .appName(appName)
                .master(SPARK_MASTER)
                // Default is 200 partitions after a join/groupBy - far too many for 10 rows
                .config("spark.sql.shuffle.partitions", "4")
                .getOrCreate();
    }

    /** A whole table as a DataFrame. Spark reads it only when an action (show, count, collect) runs. */
    public static Dataset<Row> table(SparkSession spark, String table) {
        return jdbc(spark).option("dbtable", table).load();
    }

    /** The result of a SQL query that PostgreSQL runs (not Spark). */
    public static Dataset<Row> query(SparkSession spark, String sql) {
        return jdbc(spark).option("query", sql).load();
    }

    private static org.apache.spark.sql.DataFrameReader jdbc(SparkSession spark) {
        return spark.read()
                .format("jdbc")
                .option("url", DB_URL)
                .option("user", DB_USER)
                .option("password", DB_PASSWORD)
                .option("driver", "org.postgresql.Driver");
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
