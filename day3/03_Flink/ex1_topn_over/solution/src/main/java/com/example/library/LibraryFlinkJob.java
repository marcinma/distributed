package com.example.library;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.time.Duration;

/**
 * One Flink streaming job on topic "borrow-results" of the Kafka example (read only, nothing changed there).
 * <ol>
 *   <li>Flink SQL: live counts per book (BORROWED / ALREADY_BORROWED / NOT_FOUND), updated on every event</li>
 *   <li>Flink SQL: results per status in 1-minute event-time windows (Kafka record timestamp + watermark)</li>
 *   <li>DataStream API: "hot book" alert with keyed state and a timer ({@link HotBookDetector})</li>
 * </ol>
 * All three run in the same job and print to the TaskManager log
 * (prefixes "count", "window", "alert"). State and Kafka offsets are checkpointed every 10 s.
 */
public class LibraryFlinkJob {

    /** Kafka topic as a table. Same JSON as BorrowResult in the Kafka example. */
    private static final String SOURCE_DDL = """
            CREATE TABLE borrow_results (
                requestId STRING,
                isbn      STRING,
                `status`  STRING,
                message   STRING,
                book      ROW<isbn STRING, title STRING, borrowed BOOLEAN>,
                -- time of the Kafka record = event time
                ts        TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
                -- events may arrive up to 5 s out of order
                WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
            ) WITH (
                'connector' = 'kafka',
                'topic' = 'borrow-results',
                'properties.bootstrap.servers' = '%s',
                'properties.group.id' = 'flink-library',
                'scan.startup.mode' = 'earliest-offset',
                'format' = 'json',
                'json.ignore-parse-errors' = 'true'
            )
            """;

    public static void main(String[] args) throws Exception {
        String bootstrapServers = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Snapshot of all state + Kafka offsets every 10 s. After a failure the job restarts from the last one.
        env.enableCheckpointing(10_000);

        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
        // 3 partitions, few events: a partition without events must not stop the watermark (event time)
        tableEnv.getConfig().set("table.exec.source.idle-timeout", "10 s");
        tableEnv.executeSql(SOURCE_DDL.formatted(bootstrapServers));

        // 1. Live counts per book. Never ends: every new event updates the row of its book.
        //    Output is a changelog: +I = new row, -U/+U = old/new value of an updated row.
        Table perBook = tableEnv.sqlQuery("""
                SELECT isbn,
                       SUM(CASE WHEN `status` = 'BORROWED'         THEN 1 ELSE 0 END) AS borrowed,
                       SUM(CASE WHEN `status` = 'ALREADY_BORROWED' THEN 1 ELSE 0 END) AS refused,
                       SUM(CASE WHEN `status` = 'NOT_FOUND'        THEN 1 ELSE 0 END) AS not_found
                FROM borrow_results
                WHERE isbn IS NOT NULL
                GROUP BY isbn
                """);
        tableEnv.toChangelogStream(perBook).print("count").name("print-counts");

        // 2. Tumbling 1-minute windows by event time. A window is printed once, when the
        //    watermark passes its end (= after an event that is more than 5 s later than the window end).
        Table perMinute = tableEnv.sqlQuery("""
                SELECT window_start, window_end, `status`, COUNT(*) AS results
                FROM TABLE(TUMBLE(TABLE borrow_results, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
                GROUP BY window_start, window_end, `status`
                """);
        tableEnv.toDataStream(perMinute).print("window").name("print-windows");

        // 3. Hot book alert: per book (keyBy isbn) count refused requests in a 1-minute period.
        Table refused = tableEnv.sqlQuery("""
                SELECT isbn, message
                FROM borrow_results
                WHERE `status` = 'ALREADY_BORROWED' AND isbn IS NOT NULL
                """);
        tableEnv.toDataStream(refused)
                .keyBy(row -> row.<String>getFieldAs("isbn"), Types.STRING)
                .process(new HotBookDetector(3, Duration.ofMinutes(1)))
                .name("hot-book-detector")
                .print("alert").name("print-alerts");

        env.execute("library-flink");
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }

    private LibraryFlinkJob() {
    }
}
