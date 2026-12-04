package com.example.library;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import static org.apache.flink.table.api.Expressions.$;

/**
 * Exercise 04/ex1: PostgreSQL tables "borrowings" and "books" as Flink CDC tables.
 * <ol>
 *   <li>print the changelog of borrowings (prefix "borrowings")</li>
 *   <li>a live SQL query on the CDC table: books borrowed right now, per borrower (prefix "open")</li>
 * </ol>
 * Checkpoints every 10 s: they store the WAL position (LSN) of the CDC source together with the state.
 * After a failure the job continues from the last checkpoint – no new snapshot.
 *
 * Start: flink run -d -c com.example.library.BorrowingsCdcJob /jobs/library-flink-cdc.jar
 */
public class BorrowingsCdcJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Needed by postgres-cdc: the snapshot chunks and the LSN are committed with checkpoints
        env.enableCheckpointing(10_000);

        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.createTable("borrowings", CdcTables.borrowings("flink_ex1_borrowings", "initial"));
        tEnv.createTable("books", CdcTables.books("flink_ex1_books", "initial"));

        // 1. The raw changelog of a CDC table (Table API, no SQL text)
        Table borrowings = tEnv.from("borrowings")
                .select($("id"), $("isbn"), $("borrower"), $("borrowed_at"), $("returned_at"));
        tEnv.toChangelogStream(borrowings).print("borrowings").name("print-borrowings");

        // 2. A continuous query: it never ends, its result changes with every change in PostgreSQL
        Table open = tEnv.sqlQuery("""
                SELECT br.borrower, COUNT(*) AS open_loans, LISTAGG(b.title, ', ') AS titles
                FROM borrowings br
                JOIN books b ON b.isbn = br.isbn
                WHERE br.returned_at IS NULL
                GROUP BY br.borrower
                """);
        tEnv.toChangelogStream(open).print("open").name("print-open-loans");

        env.execute("cdc-borrowings");
    }

    private BorrowingsCdcJob() {
    }
}
