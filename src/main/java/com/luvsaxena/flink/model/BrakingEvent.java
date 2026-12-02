package com.luvsaxena.flink.model;

/**
 * One vehicle event. Public fields + public no-arg constructor make this a Flink POJO,
 * so Flink can use its efficient POJO serializer instead of falling back to Kryo.
 */
public class BrakingEvent {
    public String eventId;
    public String vehicleId;
    public long eventTimeMs;
    public String type;

    public BrakingEvent() {
    }

    public BrakingEvent(String eventId, String vehicleId, long eventTimeMs, String type) {
        this.eventId = eventId;
        this.vehicleId = vehicleId;
        this.eventTimeMs = eventTimeMs;
        this.type = type;
    }

    @Override
    public String toString() {
        return "BrakingEvent{" + eventId + ", " + vehicleId + ", " + eventTimeMs + ", " + type + "}";
    }
}
