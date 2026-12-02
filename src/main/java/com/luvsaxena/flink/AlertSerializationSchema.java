package com.luvsaxena.flink;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.luvsaxena.flink.model.Alert;
import java.nio.charset.StandardCharsets;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Writes each alert as JSON, using the deterministic alertKey as the Kafka record key. */
public class AlertSerializationSchema implements KafkaRecordSerializationSchema<Alert> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String topic;

    public AlertSerializationSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(Alert alert, KafkaSinkContext context, Long timestamp) {
        try {
            return new ProducerRecord<>(
                    topic,
                    alert.alertKey.getBytes(StandardCharsets.UTF_8),
                    MAPPER.writeValueAsBytes(alert));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize alert " + alert, e);
        }
    }
}
