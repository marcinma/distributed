package com.example.library;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * Exercise 03/ex1: three more Flink SQL patterns on topic borrow-results.
 * <ol>
 *   <li>"top": continuous Top-N – the 3 most requested books (all statuses = demand), updated with every event</li>
 *   <li>"window-top": Top-2 books per 1-minute event-time window (window TVF + ROW_NUMBER), printed once per window</li>
 *   <li>"over": OVER aggregation – for every request, how many requests the same book had in the last minute</li>
 * </ol>
 * Start: flink run -d -c com.example.library.TopBooksJob /jobs/library-flink.jar
 */
public class TopBooksJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.getConfig().set("table.exec.source.idle-timeout", "10 s");
        tEnv.executeSql(KafkaTables.BORROW_RESULTS_DDL.formatted(KafkaTables.bootstrapServers(), "flink-top-books"));

        // 1. Continuous Top-N. The inner query is an updating table (counts); ROW_NUMBER over it gives a ranking
        //    that changes when the counts change: rows enter (+I), leave (-D) or change rank (-U/+U).
        Table top = tEnv.sqlQuery("""
                SELECT isbn, requests, rn
                FROM (
                    SELECT isbn, requests,
                           ROW_NUMBER() OVER (ORDER BY requests DESC) AS rn
                    FROM (SELECT isbn, COUNT(*) AS requests
                          FROM borrow_results
                          WHERE isbn IS NOT NULL
                          GROUP BY isbn)
                )
                WHERE rn <= 3
                """);
        tEnv.toChangelogStream(top).print("top").name("print-top");

        // 2. Window Top-N: one ranking per 1-minute window, final when the watermark passes the window end.
        Table windowTop = tEnv.sqlQuery("""
                SELECT window_start, window_end, isbn, requests, rn
                FROM (
                    SELECT *, ROW_NUMBER() OVER (PARTITION BY window_start, window_end
                                                 ORDER BY requests DESC) AS rn
                    FROM (SELECT window_start, window_end, isbn, COUNT(*) AS requests
                          FROM TABLE(TUMBLE(TABLE borrow_results, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
                          WHERE isbn IS NOT NULL
                          GROUP BY window_start, window_end, isbn)
                )
                WHERE rn <= 2
                """);
        tEnv.toDataStream(windowTop).print("window-top").name("print-window-top");

        // 3. OVER aggregation: a value per INPUT row (no grouping into one row), here a sliding count
        //    over the last minute of event time for the same book. Append-only output.
        Table over = tEnv.sqlQuery("""
                SELECT ts, isbn, `status`,
                       COUNT(*) OVER (PARTITION BY isbn ORDER BY ts
                                      RANGE BETWEEN INTERVAL '1' MINUTE PRECEDING AND CURRENT ROW) AS requests_last_minute
                FROM borrow_results
                WHERE isbn IS NOT NULL
                """);
        tEnv.toDataStream(over).print("over").name("print-over");

        env.execute("top-books");
    }

    private TopBooksJob() {
    }
}
