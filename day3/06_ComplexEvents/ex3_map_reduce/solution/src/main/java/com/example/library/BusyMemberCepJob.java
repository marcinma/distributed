package com.example.library;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternStream;
import org.apache.flink.cep.functions.PatternProcessFunction;
import org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Exercise 06/ex1 – Complex Event Processing: "a member borrows 3 books within 10 minutes".
 *
 *   CDC borrowings -> BORROWED/RETURNED events (event time) -> keyBy(borrower) -> CEP pattern -> alert
 *
 * Pattern: BORROWED, then BORROWED, then BORROWED (other events in between are allowed), all within 10 minutes
 * of EVENT time (borrowed_at), per member. After a match, the next match starts after its last event
 * (no overlapping alerts for 4 borrows in a row).
 *
 * Start: flink run -d -c com.example.library.BusyMemberCepJob /jobs/library-flink-cdc.jar
 */
public class BusyMemberCepJob {

    static final int BORROWS = 3;
    static final Duration WITHIN = Duration.ofMinutes(10);

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);   // CEP keeps partial matches in state -> checkpointed too
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        // latest-offset: only NEW changes (the old borrowings of the snapshot are months apart anyway)
        DataStream<BorrowingChange> changes = BorrowingChanges.fromCdc(tEnv, "flink_cep_ex1", "latest-offset");
        changes.print("change").name("print-changes");

        KeyedStream<BorrowingChange, String> byMember = changes.keyBy(c -> c.borrower, Types.STRING);

        Pattern<BorrowingChange, ?> pattern = Pattern
                .<BorrowingChange>begin("borrows", AfterMatchSkipStrategy.skipPastLastEvent())
                .where(SimpleCondition.of(BorrowingChange::isBorrow))
                .times(BORROWS)          // 3 x; "relaxed contiguity": RETURNED events in between are skipped
                .within(WITHIN);         // first to last event at most 10 minutes apart (event time)

        PatternStream<BorrowingChange> patternStream = CEP.pattern(byMember, pattern).inEventTime();

        patternStream
                .process(new PatternProcessFunction<BorrowingChange, String>() {
                    @Override
                    public void processMatch(Map<String, List<BorrowingChange>> match, Context ctx, Collector<String> out) {
                        List<BorrowingChange> borrows = match.get("borrows");
                        out.collect("BUSY MEMBER " + borrows.get(0).borrower + ": " + borrows.size()
                                + " books within " + WITHIN.toMinutes() + " min -> "
                                + borrows.stream().map(b -> b.isbn).collect(Collectors.joining(", ")));
                    }
                })
                .name("busy-member-pattern")
                .uid("busy-member-pattern")
                .print("busy")
                .name("print-busy");

        env.execute("cep-busy-member");
    }

    private BusyMemberCepJob() {
    }
}
