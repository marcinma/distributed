package com.example.library;

/**
 * Kafka topic "borrow-results" as a Flink SQL table (same DDL as in LibraryFlinkJob), for the exercises of 03_Flink.
 */
public final class KafkaTables {

    /** %s = bootstrap servers, %s = consumer group id */
    static final String BORROW_RESULTS_DDL = """
            CREATE TABLE borrow_results (
                requestId STRING,
                isbn      STRING,
                `status`  STRING,
                message   STRING,
                book      ROW<isbn STRING, title STRING, borrowed BOOLEAN>,
                ts        TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
                WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
            ) WITH (
                'connector' = 'kafka',
                'topic' = 'borrow-results',
                'properties.bootstrap.servers' = '%s',
                'properties.group.id' = '%s',
                'scan.startup.mode' = 'earliest-offset',
                'format' = 'json',
                'json.ignore-parse-errors' = 'true'
            )
            """;

    private KafkaTables() {
    }

    static String bootstrapServers() {
        String value = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        return value == null || value.isBlank() ? "kafka:9092" : value;
    }
}
