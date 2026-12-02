package com.luvsaxena.flink;

import static org.assertj.core.api.Assertions.assertThat;

import com.luvsaxena.flink.model.BrakingEvent;
import org.junit.jupiter.api.Test;

class EventParserTest {

    @Test
    void parsesAValidEvent() {
        BrakingEvent e = EventParser.parse(
                "{\"eventId\":\"e1\",\"vehicleId\":\"V1\",\"eventTimeMs\":1700000000000,\"type\":\"HARSH_BRAKING\"}");

        assertThat(e).isNotNull();
        assertThat(e.eventId).isEqualTo("e1");
        assertThat(e.vehicleId).isEqualTo("V1");
        assertThat(e.eventTimeMs).isEqualTo(1_700_000_000_000L);
        assertThat(e.type).isEqualTo("HARSH_BRAKING");
    }

    @Test
    void returnsNullForInvalidJson() {
        assertThat(EventParser.parse("not json")).isNull();
        assertThat(EventParser.parse("")).isNull();
        assertThat(EventParser.parse(null)).isNull();
    }

    @Test
    void returnsNullWhenARequiredFieldIsMissing() {
        assertThat(EventParser.parse("{\"vehicleId\":\"V1\",\"eventTimeMs\":1,\"type\":\"HARSH_BRAKING\"}")).isNull();
        assertThat(EventParser.parse("{\"eventId\":\"e1\",\"eventTimeMs\":1,\"type\":\"HARSH_BRAKING\"}")).isNull();
        assertThat(EventParser.parse("{\"eventId\":\"e1\",\"vehicleId\":\"V1\",\"type\":\"HARSH_BRAKING\"}")).isNull();
    }
}
