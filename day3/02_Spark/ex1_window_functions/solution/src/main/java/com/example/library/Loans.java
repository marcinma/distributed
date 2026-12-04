package com.example.library;

import org.apache.spark.sql.SparkSession;

/**
 * Shared views for the 02_Spark exercises: books, borrowings and "loans" (borrowings + duration in days).
 * <p>
 * Open loans (returned_at IS NULL) are counted until REPORT_DATE (env, default 2026-11-30), not until "now",
 * so the results are the same on every run.
 */
public final class Loans {

    static final String REPORT_DATE = env("REPORT_DATE", "2026-11-30");

    private Loans() {
    }

    /** Registers the temporary views books, borrowings and loans. */
    public static void register(SparkSession spark) {
        SparkLibrary.table(spark, "books").createOrReplaceTempView("books");
        SparkLibrary.table(spark, "borrowings").createOrReplaceTempView("borrowings");
        spark.sql("""
                SELECT br.id, br.isbn, b.title, br.borrower, br.borrowed_at, br.returned_at,
                       DATEDIFF(CAST(COALESCE(br.returned_at, TIMESTAMP '%s 00:00:00') AS DATE),
                                CAST(br.borrowed_at AS DATE)) AS days
                FROM borrowings br
                JOIN books b ON b.isbn = br.isbn
                """.formatted(REPORT_DATE)).createOrReplaceTempView("loans");
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
