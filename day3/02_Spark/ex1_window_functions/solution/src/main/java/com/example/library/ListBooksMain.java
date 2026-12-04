package com.example.library;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import java.io.IOException;

import java.util.List;

/**
 * Example 1: list all books.
 * <p>
 * Table {@code books} (PostgreSQL) -> DataFrame (rows) -> typed {@code Dataset<Book>} -> print.
 */
public class ListBooksMain {

    public static void main(String[] args) throws IOException {
        try (SparkSession spark = SparkLibrary.start("list-books")) {

            // Untyped DataFrame -> typed Dataset<Book>: columns are matched to bean properties by name
            Dataset<Book> books = SparkLibrary.table(spark, "books")
                    .as(Encoders.bean(Book.class))
                    .orderBy("isbn");

            System.out.println("== Schema (read from PostgreSQL by JDBC)");
            books.printSchema();

            System.out.println("== Books, as a Spark table");
            books.show(false);

            // collectAsList() brings all rows to the driver - fine for 5 books, not for big data
            System.out.println("== Books, as Java objects");
            List<Book> list = books.collectAsList();
            list.forEach(System.out::println);

            long borrowed = list.stream().filter(Book::isBorrowed).count();
            System.out.printf("%d books, %d borrowed%n", list.size(), borrowed);
        }
    }
}
