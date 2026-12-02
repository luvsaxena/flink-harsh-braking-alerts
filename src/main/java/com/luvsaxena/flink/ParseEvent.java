package com.luvsaxena.flink;

import com.luvsaxena.flink.model.BrakingEvent;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

/** Drops records that cannot be parsed instead of failing the whole job. */
public class ParseEvent implements FlatMapFunction<String, BrakingEvent> {
    @Override
    public void flatMap(String value, Collector<BrakingEvent> out) {
        BrakingEvent event = EventParser.parse(value);
        if (event != null) {
            out.collect(event);
        }
    }
}
