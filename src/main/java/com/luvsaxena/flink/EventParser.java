package com.luvsaxena.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.luvsaxena.flink.model.BrakingEvent;

/** Parses the JSON events read from Kafka. Invalid records return null and are dropped. */
public final class EventParser {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private EventParser() {
    }

    /**
     * Expected JSON: {"eventId":"e1","vehicleId":"V1","eventTimeMs":1700000000000,"type":"HARSH_BRAKING"}
     *
     * @return the event, or null if the record is not valid JSON or a required field is missing
     */
    public static BrakingEvent parse(String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            JsonNode n = MAPPER.readTree(json);
            if (n == null || !n.hasNonNull("eventId") || !n.hasNonNull("vehicleId")
                    || !n.hasNonNull("eventTimeMs") || !n.hasNonNull("type")) {
                return null;
            }
            return new BrakingEvent(
                    n.get("eventId").asText(),
                    n.get("vehicleId").asText(),
                    n.get("eventTimeMs").asLong(),
                    n.get("type").asText());
        } catch (Exception e) {
            return null;
        }
    }
}
