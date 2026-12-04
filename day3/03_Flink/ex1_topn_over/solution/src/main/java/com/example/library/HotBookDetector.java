package com.example.library;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * "Hot book" alert: a book gets {@code threshold} or more ALREADY_BORROWED answers within {@code period}
 * -> many readers want a book that is not available (for example: buy a second copy).
 * <p>
 * Runs once per book (the stream is keyed by isbn), so the state below is <b>per book</b>:
 * <ul>
 *   <li>{@code refused} - refused requests in the current period (ValueState, part of every checkpoint)</li>
 *   <li>a processing-time timer at the end of the period, registered with the first refused request</li>
 * </ul>
 * Processing time (wall clock), so the timer also fires when no more events arrive.
 * State and timers survive a TaskManager failure: they are restored from the last checkpoint.
 */
public class HotBookDetector extends KeyedProcessFunction<String, Row, String> {

    private final int threshold;
    private final long periodMillis;

    private transient ValueState<Integer> refused;

    public HotBookDetector(int threshold, Duration period) {
        this.threshold = threshold;
        this.periodMillis = period.toMillis();
    }

    @Override
    public void open(OpenContext openContext) {
        refused = getRuntimeContext().getState(new ValueStateDescriptor<>("refused", Types.INT));
    }

    @Override
    public void processElement(Row row, Context ctx, Collector<String> out) throws Exception {
        Integer count = refused.value();
        if (count == null) {
            // First refused request for this book: the period starts now
            count = 0;
            ctx.timerService().registerProcessingTimeTimer(
                    ctx.timerService().currentProcessingTime() + periodMillis);
        }
        count++;
        refused.update(count);

        if (count == threshold) {
            out.collect("HIGH DEMAND " + ctx.getCurrentKey() + ": " + count + " refused requests within "
                    + periodMillis / 1000 + " s - " + row.getFieldAs("message"));
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        Integer count = refused.value();
        if (count != null && count >= threshold) {
            out.collect("Period ended for " + ctx.getCurrentKey() + ": " + count + " refused requests");
        }
        // Next refused request starts a new period
        refused.clear();
    }
}
