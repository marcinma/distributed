package com.example.library;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * CDC table "borrowings" -> stream of business events (BORROWED / RETURNED) with EVENT TIME (exercise 06).
 *
 *   +I row                         -> BORROWED at borrowed_at   (+ RETURNED at returned_at, if already set: snapshot)
 *   +U row with returned_at set    -> RETURNED at returned_at
 *   -U, -D                         -> ignored
 *
 * Watermarks: events may be up to 5 s out of order; a parallel subtask without events is "idle" after 10 s,
 * so it does not hold back the watermark. Event time only moves forward when NEW events arrive.
 */
public final class BorrowingChanges {

    private BorrowingChanges() {
    }

    public static DataStream<BorrowingChange> fromCdc(StreamTableEnvironment tEnv, String slotName, String startupMode) {
        tEnv.createTable("borrowings", CdcTables.borrowings(slotName, startupMode));

        return tEnv.toChangelogStream(tEnv.from("borrowings"))
                .flatMap(BorrowingChanges::toChanges)
                .returns(TypeInformation.of(BorrowingChange.class))
                .name("to-borrowing-changes")
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<BorrowingChange>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((change, recordTimestamp) -> change.eventTime)
                        .withIdleness(Duration.ofSeconds(10)))
                .name("event-time");
    }

    static void toChanges(Row row, Collector<BorrowingChange> out) {
        long id = row.<Long>getFieldAs("id");
        String isbn = row.getFieldAs("isbn");
        String borrower = row.getFieldAs("borrower");
        LocalDateTime borrowedAt = row.getFieldAs("borrowed_at");
        LocalDateTime returnedAt = row.getFieldAs("returned_at");

        if (row.getKind() == RowKind.INSERT) {
            out.collect(new BorrowingChange(id, isbn, borrower, BorrowingChange.BORROWED, millis(borrowedAt)));
            if (returnedAt != null) {
                out.collect(new BorrowingChange(id, isbn, borrower, BorrowingChange.RETURNED, millis(returnedAt)));
            }
        } else if (row.getKind() == RowKind.UPDATE_AFTER && returnedAt != null) {
            out.collect(new BorrowingChange(id, isbn, borrower, BorrowingChange.RETURNED, millis(returnedAt)));
        }
    }

    /** TIMESTAMP without time zone, written by PostgreSQL in UTC (container default) -> epoch ms */
    static long millis(LocalDateTime time) {
        return time.toInstant(ZoneOffset.UTC).toEpochMilli();
    }
}
