package com.luvsaxena.flink;

import static org.assertj.core.api.Assertions.assertThat;

import com.luvsaxena.flink.model.Alert;
import com.luvsaxena.flink.model.BrakingEvent;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

/**
 * Runs the real pipeline on Flink's local runtime with in-memory input. No Kafka needed.
 * The source is bounded, so when the input ends Flink emits a final watermark that closes every window.
 */
class HarshBrakingPipelineTest {

    private static final long MINUTE = 60_000L;
    private static final long WINDOW = 10 * MINUTE;
    /** Start of an event-time window, so test offsets are easy to reason about. */
    private static final long T0 = 1_700_000_000_000L / WINDOW * WINDOW;
    private static final int THRESHOLD = 3;

    private static BrakingEvent braking(String id, String vehicle, long offsetMs) {
        return new BrakingEvent(id, vehicle, T0 + offsetMs, "HARSH_BRAKING");
    }

    private static List<Alert> run(List<BrakingEvent> events) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        DataStream<BrakingEvent> input = env.fromData(events, TypeInformation.of(BrakingEvent.class));
        DataStream<Alert> alerts = HarshBrakingPipeline.build(input, THRESHOLD, 10, 5, 60);
        List<Alert> result = new ArrayList<>();
        try (CloseableIterator<Alert> it = alerts.executeAndCollect()) {
            it.forEachRemaining(result::add);
        }
        result.sort(Comparator.comparing((Alert a) -> a.vehicleId).thenComparingLong(a -> a.windowStartMs));
        return result;
    }

    @Test
    void alertsWhenThresholdIsReachedInOneWindow() throws Exception {
        List<Alert> alerts = run(List.of(
                braking("e1", "V1", 1 * MINUTE),
                braking("e2", "V1", 2 * MINUTE),
                braking("e3", "V1", 3 * MINUTE)));

        assertThat(alerts).hasSize(1);
        Alert alert = alerts.get(0);
        assertThat(alert.vehicleId).isEqualTo("V1");
        assertThat(alert.count).isEqualTo(3);
        assertThat(alert.windowStartMs).isEqualTo(T0);
        assertThat(alert.windowEndMs).isEqualTo(T0 + WINDOW);
        assertThat(alert.alertKey).isEqualTo("V1:" + T0);
    }

    @Test
    void noAlertBelowThreshold() throws Exception {
        List<Alert> alerts = run(List.of(
                braking("e1", "V1", 1 * MINUTE),
                braking("e2", "V1", 2 * MINUTE)));

        assertThat(alerts).isEmpty();
    }

    @Test
    void replayingTheSameEventsDoesNotInflateTheCountOrRepeatTheAlert() throws Exception {
        List<BrakingEvent> once = List.of(
                braking("e1", "V1", 1 * MINUTE),
                braking("e2", "V1", 2 * MINUTE),
                braking("e3", "V1", 3 * MINUTE));
        List<BrakingEvent> twice = new ArrayList<>(once);
        twice.addAll(once); // same event ids delivered a second time

        List<Alert> alerts = run(twice);

        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).count).isEqualTo(3); // not 6
        assertThat(alerts).isEqualTo(run(once));      // same result as a clean run
    }

    @Test
    void duplicatesAloneDoNotReachTheThreshold() throws Exception {
        // One event delivered three times is still one event.
        List<Alert> alerts = run(List.of(
                braking("e1", "V1", 1 * MINUTE),
                braking("e1", "V1", 1 * MINUTE),
                braking("e1", "V1", 1 * MINUTE)));

        assertThat(alerts).isEmpty();
    }

    @Test
    void eventsInDifferentWindowsAreNotCombined() throws Exception {
        List<Alert> alerts = run(List.of(
                braking("e1", "V1", 1 * MINUTE),
                braking("e2", "V1", 2 * MINUTE),
                braking("e3", "V1", WINDOW + 1 * MINUTE),
                braking("e4", "V1", WINDOW + 2 * MINUTE)));

        assertThat(alerts).isEmpty();
    }

    @Test
    void eachVehicleIsCountedSeparately() throws Exception {
        List<Alert> alerts = run(List.of(
                braking("a1", "V1", 1 * MINUTE),
                braking("a2", "V1", 2 * MINUTE),
                braking("a3", "V1", 3 * MINUTE),
                braking("b1", "V2", 1 * MINUTE),
                braking("b2", "V2", 2 * MINUTE)));

        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).vehicleId).isEqualTo("V1");
    }

    @Test
    void outOfOrderEventsInsideTheWindowAreStillCounted() throws Exception {
        List<Alert> alerts = run(List.of(
                braking("e3", "V1", 3 * MINUTE),
                braking("e1", "V1", 1 * MINUTE),
                braking("e2", "V1", 2 * MINUTE)));

        assertThat(alerts).hasSize(1);
        assertThat(alerts.get(0).count).isEqualTo(3);
    }

    @Test
    void otherEventTypesAreIgnored() throws Exception {
        List<Alert> alerts = run(List.of(
                braking("e1", "V1", 1 * MINUTE),
                braking("e2", "V1", 2 * MINUTE),
                new BrakingEvent("e3", "V1", T0 + 3 * MINUTE, "OVERSPEED")));

        assertThat(alerts).isEmpty();
    }

    @Test
    void sameVehicleGetsOneAlertPerBusyWindow() throws Exception {
        List<Alert> alerts = run(List.of(
                braking("e1", "V1", 1 * MINUTE),
                braking("e2", "V1", 2 * MINUTE),
                braking("e3", "V1", 3 * MINUTE),
                braking("e4", "V1", WINDOW + 1 * MINUTE),
                braking("e5", "V1", WINDOW + 2 * MINUTE),
                braking("e6", "V1", WINDOW + 3 * MINUTE)));

        assertThat(alerts).hasSize(2);
        assertThat(alerts.get(0).alertKey).isEqualTo("V1:" + T0);
        assertThat(alerts.get(1).alertKey).isEqualTo("V1:" + (T0 + WINDOW));
    }
}
