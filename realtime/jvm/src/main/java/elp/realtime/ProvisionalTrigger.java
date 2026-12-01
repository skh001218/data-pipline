package elp.realtime;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.windowing.triggers.EventTimeTrigger;
import org.apache.flink.streaming.api.windowing.triggers.Trigger;
import org.apache.flink.streaming.api.windowing.triggers.TriggerResult;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;

final class ProvisionalTrigger extends Trigger<Object, TimeWindow> {
    private static final long serialVersionUID = 1L;
    private static final long EARLY_DELAY_MS = 750L;
    private static final ValueStateDescriptor<Long> EARLY_TIMER =
            new ValueStateDescriptor<>("provisional-early-timer", Long.class);

    private final EventTimeTrigger eventTime = EventTimeTrigger.create();

    @Override
    public TriggerResult onElement(Object element, long timestamp, TimeWindow window, TriggerContext ctx)
            throws Exception {
        TriggerResult result = eventTime.onElement(element, timestamp, window, ctx);
        if (result.isFire()) {
            cancelEarlyTimer(ctx);
            return result;
        }

        // Flink checkpoints the window-scoped deadline along with its registered timer.
        ValueState<Long> pending = ctx.getPartitionedState(EARLY_TIMER);
        if (pending.value() == null) {
            long deadline = ctx.getCurrentProcessingTime() + EARLY_DELAY_MS;
            pending.update(deadline);
            ctx.registerProcessingTimeTimer(deadline);
        }
        return result;
    }

    @Override
    public TriggerResult onProcessingTime(long time, TimeWindow window, TriggerContext ctx) throws Exception {
        ValueState<Long> pending = ctx.getPartitionedState(EARLY_TIMER);
        Long deadline = pending.value();
        if (deadline == null || deadline != time) {
            return TriggerResult.CONTINUE;
        }
        pending.clear();
        return TriggerResult.FIRE;
    }

    @Override
    public TriggerResult onEventTime(long time, TimeWindow window, TriggerContext ctx) throws Exception {
        TriggerResult result = eventTime.onEventTime(time, window, ctx);
        if (result.isFire()) {
            cancelEarlyTimer(ctx);
        }
        return result;
    }

    @Override
    public void clear(TimeWindow window, TriggerContext ctx) throws Exception {
        eventTime.clear(window, ctx);
        cancelEarlyTimer(ctx);
    }

    private static void cancelEarlyTimer(TriggerContext ctx) throws Exception {
        ValueState<Long> pending = ctx.getPartitionedState(EARLY_TIMER);
        Long deadline = pending.value();
        if (deadline != null) {
            ctx.deleteProcessingTimeTimer(deadline);
            pending.clear();
        }
    }
}
