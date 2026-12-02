package com.luvsaxena.flink;

import com.luvsaxena.flink.model.Alert;
import com.luvsaxena.flink.model.BrakingEvent;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

/**
 * The job logic, kept separate from Kafka so it can be tested with plain in-memory data.
 *
 * <p>Flow: keep only HARSH_BRAKING events, assign event time and watermarks, key by vehicle,
 * de-duplicate by event id, count per 10-minute event-time tumbling window, alert at >= threshold.
 */
public final class HarshBrakingPipeline {

    public static final String HARSH_BRAKING = "HARSH_BRAKING";

    private HarshBrakingPipeline() {
    }

    public static DataStream<Alert> build(
            DataStream<BrakingEvent> input,
            int threshold,
            long windowMinutes,
            long maxOutOfOrdernessSeconds,
            long dedupeTtlMinutes) {

        WatermarkStrategy<BrakingEvent> watermarks = WatermarkStrategy
                .<BrakingEvent>forBoundedOutOfOrderness(Duration.ofSeconds(maxOutOfOrdernessSeconds))
                // Idle parallel subtasks (no Kafka partition assigned) must not hold the watermark back.
                .withIdleness(Duration.ofSeconds(5))
                .withTimestampAssigner((event, recordTimestamp) -> event.eventTimeMs);

        return input
                .filter(event -> HARSH_BRAKING.equals(event.type))
                .assignTimestampsAndWatermarks(watermarks)
                .keyBy(event -> event.vehicleId)
                .process(new DeduplicateByEventId(dedupeTtlMinutes))
                .keyBy(event -> event.vehicleId)
                .window(TumblingEventTimeWindows.of(Time.minutes(windowMinutes)))
                .process(new CountOverThreshold(threshold));
    }
}
