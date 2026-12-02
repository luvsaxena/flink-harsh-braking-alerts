package com.luvsaxena.flink;

import com.luvsaxena.flink.model.Alert;
import com.luvsaxena.flink.model.BrakingEvent;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Called once per vehicle per window when the window closes (event time passes its end). */
public class CountOverThreshold extends ProcessWindowFunction<BrakingEvent, Alert, String, TimeWindow> {

    private final int threshold;

    public CountOverThreshold(int threshold) {
        this.threshold = threshold;
    }

    @Override
    public void process(String vehicleId, Context context, Iterable<BrakingEvent> events, Collector<Alert> out) {
        int count = 0;
        for (BrakingEvent ignored : events) {
            count++;
        }
        if (count >= threshold) {
            long start = context.window().getStart();
            long end = context.window().getEnd();
            out.collect(new Alert(vehicleId + ":" + start, vehicleId, start, end, count));
        }
    }
}
