package com.example.library;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;

import java.io.IOException;

/**
 * Example 2: count borrowed books.
 * <ol>
 *   <li>Spark SQL: how often each book was borrowed</li>
 *   <li>Spark SQL: borrowed right now (not returned)</li>
 *   <li>Spark SQL: borrowings per borrower</li>
 *   <li>The same counts with the Dataset API (no SQL text)</li>
 *   <li>The same count, but PostgreSQL runs the SQL (Spark only gets the result)</li>
 * </ol>
 * In 1-4 Spark reads the tables and does the join/group/count itself.
 */
public class CountBorrowedMain {

    public static void main(String[] args) throws IOException {
        try (SparkSession spark = SparkLibrary.start("count-borrowed")) {

            Dataset<Row> books = SparkLibrary.table(spark, "books");
            Dataset<Row> borrowings = SparkLibrary.table(spark, "borrowings");

            // Register the DataFrames as temporary views, so Spark SQL can use them by name
            books.createOrReplaceTempView("books");
            borrowings.createOrReplaceTempView("borrowings");

            System.out.println("== 1. Spark SQL: how often each book was borrowed");
            // LEFT JOIN + COUNT(br.id): books never borrowed are shown with 0
            spark.sql("""
                    SELECT b.isbn, b.title, COUNT(br.id) AS times_borrowed
                    FROM books b
                    LEFT JOIN borrowings br ON br.isbn = b.isbn
                    GROUP BY b.isbn, b.title
                    ORDER BY times_borrowed DESC, b.isbn
                    """).show(false);

            System.out.println("== 2. Spark SQL: borrowed right now (returned_at IS NULL)");
            spark.sql("""
                    SELECT COUNT(*) AS borrowed_now
                    FROM borrowings
                    WHERE returned_at IS NULL
                    """).show();
            spark.sql("""
                    SELECT br.borrower, b.title, br.borrowed_at
                    FROM borrowings br
                    JOIN books b ON b.isbn = br.isbn
                    WHERE br.returned_at IS NULL
                    ORDER BY br.borrowed_at
                    """).show(false);

            System.out.println("== 3. Spark SQL: borrowings per borrower");
            spark.sql("""
                    SELECT borrower,
                           COUNT(*)                        AS total,
                           COUNT_IF(returned_at IS NULL)   AS not_returned
                    FROM borrowings
                    GROUP BY borrower
                    ORDER BY total DESC, borrower
                    """).show();

            System.out.println("== 4. Dataset API: same as 1 and 2, without SQL text");
            books.join(borrowings, books.col("isbn").equalTo(borrowings.col("isbn")), "left")
                    .groupBy(books.col("isbn"), books.col("title"))
                    .agg(count(borrowings.col("id")).as("times_borrowed"))
                    .orderBy(col("times_borrowed").desc(), col("isbn"))
                    .show(false);
            long borrowedNow = borrowings.filter(col("returned_at").isNull()).count();
            System.out.println("Borrowed right now: " + borrowedNow);

            System.out.println("== 5. SQL run by PostgreSQL (JDBC option \"query\"), Spark gets 1 row");
            SparkLibrary.query(spark, """
                    SELECT COUNT(*) AS borrowed_now
                    FROM borrowings
                    WHERE returned_at IS NULL
                    """).show();
        }
    }
}
