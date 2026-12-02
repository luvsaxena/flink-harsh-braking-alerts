package com.luvsaxena.flink.model;

import java.util.Objects;

/**
 * Alert raised when a vehicle has at least {@code threshold} harsh-braking events in a window.
 * {@code alertKey} is deterministic (vehicleId:windowStart), so the same window always produces
 * the same key and a downstream consumer can de-duplicate on it.
 */
public class Alert {
    public String alertKey;
    public String vehicleId;
    public long windowStartMs;
    public long windowEndMs;
    public int count;

    public Alert() {
    }

    public Alert(String alertKey, String vehicleId, long windowStartMs, long windowEndMs, int count) {
        this.alertKey = alertKey;
        this.vehicleId = vehicleId;
        this.windowStartMs = windowStartMs;
        this.windowEndMs = windowEndMs;
        this.count = count;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Alert)) {
            return false;
        }
        Alert that = (Alert) o;
        return windowStartMs == that.windowStartMs
                && windowEndMs == that.windowEndMs
                && count == that.count
                && Objects.equals(alertKey, that.alertKey)
                && Objects.equals(vehicleId, that.vehicleId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(alertKey, vehicleId, windowStartMs, windowEndMs, count);
    }

    @Override
    public String toString() {
        return "Alert{" + alertKey + ", count=" + count + ", window=[" + windowStartMs + "," + windowEndMs + ")}";
    }
}
