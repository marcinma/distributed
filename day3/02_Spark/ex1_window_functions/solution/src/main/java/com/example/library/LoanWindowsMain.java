package com.example.library;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import java.io.IOException;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.round;
import static org.apache.spark.sql.functions.row_number;

/**
 * Exercise 02/ex1: window functions. A window function computes a value for EVERY row from a group of rows
 * (the window) - unlike GROUP BY, the rows stay.
 * <ol>
 *   <li>RANK / DENSE_RANK / ROW_NUMBER: books by number of loans (ties!)</li>
 *   <li>AVG OVER (PARTITION BY): each loan compared with the average loan of its book</li>
 *   <li>LAG: days a book stayed on the shelf between two loans</li>
 *   <li>Running total: days per borrower, loan by loan</li>
 *   <li>Latest borrower per book (ROW_NUMBER = 1) - with the Dataset API</li>
 * </ol>
 */
public class LoanWindowsMain {

    public static void main(String[] args) throws IOException{
        try (SparkSession spark = SparkLibrary.start("loan-windows")) {
            Loans.register(spark);

            System.out.println("== 1. Books ranked by loans: RANK leaves gaps after ties, DENSE_RANK does not");
            spark.sql("""
                    SELECT b.title, COUNT(br.id) AS loans,
                           RANK()       OVER (ORDER BY COUNT(br.id) DESC)         AS rnk,
                           DENSE_RANK() OVER (ORDER BY COUNT(br.id) DESC)         AS dense_rnk,
                           ROW_NUMBER() OVER (ORDER BY COUNT(br.id) DESC, b.isbn) AS row_num
                    FROM books b
                    LEFT JOIN borrowings br ON br.isbn = b.isbn
                    GROUP BY b.isbn, b.title
                    ORDER BY loans DESC, b.isbn
                    """).show(false);

            System.out.println("== 2. Every loan vs. the average loan of the same book (report date " + Loans.REPORT_DATE + ")");
            spark.sql("""
                    SELECT title, borrower, CAST(borrowed_at AS DATE) AS borrowed, days,
                           ROUND(AVG(days) OVER (PARTITION BY isbn), 1)        AS book_avg_days,
                           days - ROUND(AVG(days) OVER (PARTITION BY isbn), 1) AS diff
                    FROM loans
                    ORDER BY title, borrowed_at
                    """).show(false);

            System.out.println("== 3. LAG: days on the shelf since the previous return of the same book");
            spark.sql("""
                    SELECT title, borrower, CAST(borrowed_at AS DATE) AS borrowed,
                           CAST(LAG(returned_at) OVER (PARTITION BY isbn ORDER BY borrowed_at) AS DATE) AS previous_return,
                           DATEDIFF(CAST(borrowed_at AS DATE),
                                    CAST(LAG(returned_at) OVER (PARTITION BY isbn ORDER BY borrowed_at) AS DATE)) AS idle_days
                    FROM loans
                    ORDER BY title, borrowed_at
                    """).show(false);

            System.out.println("== 4. Running total of loan days per borrower");
            spark.sql("""
                    SELECT borrower, CAST(borrowed_at AS DATE) AS borrowed, title, days,
                           SUM(days) OVER (PARTITION BY borrower ORDER BY borrowed_at
                                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_days
                    FROM loans
                    ORDER BY borrower, borrowed_at
                    """).show(false);

            System.out.println("== 5. Dataset API: latest borrower per book + average days of the book");
            WindowSpec latestFirst = Window.partitionBy("isbn").orderBy(col("borrowed_at").desc());
            WindowSpec perBook = Window.partitionBy("isbn");
            spark.table("loans")
                    .withColumn("rn", row_number().over(latestFirst))
                    .withColumn("book_avg_days", round(avg("days").over(perBook), 1))
                    .filter(col("rn").equalTo(1))
                    .select("title", "borrower", "borrowed_at", "returned_at", "book_avg_days")
                    .orderBy("title")
                    .show(false);
        }
    }
}
