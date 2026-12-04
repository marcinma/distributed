package com.example.library;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.GlobalWindows;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * Exercise 06/ex3 – MAP-REDUCE with Flink on the same data (table borrowings).
 *
 * Source: the CDC table in startup mode "snapshot": Flink reads all rows once and the source ENDS
 * (bounded input). So the job ends too – like a classic MapReduce job.
 *
 * Map-reduce 1 – loans per member:
 *   map:     borrowing row        -> (borrower, 1)
 *   shuffle: keyBy(borrower)      -> all pairs of one member go to one task
 *   reduce:  (m, a) + (m, b)     -> (m, a + b)
 *
 * Map-reduce 2 – average loan length per book:
 *   map:     borrowing row        -> (isbn, days, 1)       days until returned_at, or until now if still out
 *   reduce:  sum days, sum count  -> average = days / count  (a SUM and a COUNT can be reduced, an average cannot)
 *
 * window(GlobalWindows.createWithEndOfStreamTrigger()): one window per key that fires ONCE, at the end of the input
 * -> one final line per key (without it, reduce on a stream prints every intermediate sum).
 *
 * Start (waits until the job is finished): flink run -c com.example.library.MapReduceJob /jobs/library-flink-cdc.jar
 */
public class MapReduceJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        // "snapshot": read the table once, then finish. Own slot name (each table reader needs one).
        tEnv.createTable("borrowings", CdcTables.borrowings("flink_mapreduce", "snapshot"));
        DataStream<Row> rows = tEnv.toChangelogStream(tEnv.from("borrowings"))
                .filter(row -> row.getKind() == RowKind.INSERT)   // a snapshot has only +I rows
                .name("snapshot-rows");

        // ---- Map-reduce 1: loans per member -----------------------------------------------------------------
        DataStream<Tuple2<String, Long>> memberOnes = rows
                .map(row -> Tuple2.of(row.<String>getFieldAs("borrower"), 1L))
                .returns(Types.TUPLE(Types.STRING, Types.LONG))           // lambdas lose generic types
                .name("map: (borrower, 1)");
        memberOnes.print("map").name("print-map");

        memberOnes
                .keyBy(pair -> pair.f0, Types.STRING)                     // shuffle by key
                .window(GlobalWindows.createWithEndOfStreamTrigger())
                .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1))            // reduce: add the counts
                .name("reduce: sum per borrower")
                .print("per-member").name("print-per-member");

        // ---- Map-reduce 2: average loan length (days) per book ----------------------------------------------
        rows.map(row -> Tuple3.of(row.<String>getFieldAs("isbn"), days(row), 1L))
                .returns(Types.TUPLE(Types.STRING, Types.LONG, Types.LONG))
                .name("map: (isbn, days, 1)")
                .keyBy(t -> t.f0, Types.STRING)
                .window(GlobalWindows.createWithEndOfStreamTrigger())
                .reduce((a, b) -> Tuple3.of(a.f0, a.f1 + b.f1, a.f2 + b.f2))
                .name("reduce: sum days and loans per book")
                .map(t -> String.format("%s loans=%d total_days=%d avg_days=%.1f", t.f0, t.f2, t.f1, (double) t.f1 / t.f2))
                .returns(Types.STRING)
                .print("per-book").name("print-per-book");

        env.execute("map-reduce-borrowings");
    }

    /** Length of a loan in whole days: until returned_at, or until now if the book is still out. */
    static long days(Row row) {
        LocalDateTime from = row.getFieldAs("borrowed_at");
        LocalDateTime to = row.getFieldAs("returned_at");
        return Duration.between(from, to != null ? to : LocalDateTime.now()).toDays();
    }

    private MapReduceJob() {
    }
}
