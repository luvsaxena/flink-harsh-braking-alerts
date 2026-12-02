package com.luvsaxena.flink;

import com.luvsaxena.flink.model.Alert;
import com.luvsaxena.flink.model.BrakingEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Reads vehicle events from Kafka, raises an alert when a vehicle has N or more harsh-braking
 * events in a 10-minute event-time window, and writes alerts to another topic.
 *
 * <p>Arguments (all optional): --bootstrap-servers, --input-topic, --alert-topic, --group-id,
 * --threshold, --window-minutes, --max-out-of-orderness-seconds, --dedupe-ttl-minutes
 */
public class HarshBrakingAlertJob {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String bootstrapServers = params.get("bootstrap-servers", "localhost:9092");
        String inputTopic = params.get("input-topic", "vehicle-events");
        String alertTopic = params.get("alert-topic", "vehicle-alerts");
        String groupId = params.get("group-id", "harsh-braking-alerts");
        int threshold = params.getInt("threshold", 3);
        long windowMinutes = params.getLong("window-minutes", 10);
        long maxOutOfOrdernessSeconds = params.getLong("max-out-of-orderness-seconds", 5);
        long dedupeTtlMinutes = params.getLong("dedupe-ttl-minutes", 60);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Event time is assigned later, from the event's own timestamp, so no watermarks here.
        DataStream<BrakingEvent> events = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-vehicle-events")
                .flatMap(new ParseEvent());

        DataStream<Alert> alerts = HarshBrakingPipeline.build(
                events, threshold, windowMinutes, maxOutOfOrdernessSeconds, dedupeTtlMinutes);

        KafkaSink<Alert> sink = KafkaSink.<Alert>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(new AlertSerializationSchema(alertTopic))
                // At-least-once: after a failure an alert may be written twice, but with the same key.
                // Consumers de-duplicate on the key. See README for exactly-once as a next step.
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        alerts.sinkTo(sink);
        env.execute("harsh-braking-alerts");
    }
}
