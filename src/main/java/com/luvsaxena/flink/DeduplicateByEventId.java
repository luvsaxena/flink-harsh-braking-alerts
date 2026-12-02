package com.luvsaxena.flink;

import com.luvsaxena.flink.model.BrakingEvent;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Keyed state in action: remembers which event ids this vehicle has already produced, so a
 * replayed or re-delivered event is counted once. State entries expire after a TTL so the state
 * does not grow forever.
 */
public class DeduplicateByEventId extends KeyedProcessFunction<String, BrakingEvent, BrakingEvent> {

    private final long ttlMinutes;
    private transient MapState<String, Boolean> seenEventIds;

    public DeduplicateByEventId(long ttlMinutes) {
        this.ttlMinutes = ttlMinutes;
    }

    @Override
    public void open(Configuration parameters) {
        MapStateDescriptor<String, Boolean> descriptor =
                new MapStateDescriptor<>("seen-event-ids", Types.STRING, Types.BOOLEAN);
        descriptor.enableTimeToLive(
                StateTtlConfig.newBuilder(Time.minutes(ttlMinutes))
                        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                        .build());
        seenEventIds = getRuntimeContext().getMapState(descriptor);
    }

    @Override
    public void processElement(BrakingEvent event, Context ctx, Collector<BrakingEvent> out) throws Exception {
        if (seenEventIds.contains(event.eventId)) {
            return; // duplicate, already counted
        }
        seenEventIds.put(event.eventId, Boolean.TRUE);
        out.collect(event);
    }
}
