package com.quantstream.flink.function;

import com.quantstream.flink.model.FeatureAccumulator;
import com.quantstream.flink.model.TickEvent;
import org.apache.flink.api.common.functions.AggregateFunction;

public class FeatureAggregateFunction implements AggregateFunction<TickEvent, FeatureAccumulator, FeatureAccumulator> {

    @Override
    public FeatureAccumulator createAccumulator() {
        return new FeatureAccumulator();
    }

    @Override
    public FeatureAccumulator add(TickEvent event, FeatureAccumulator acc) {
        acc.add(event.getPrice(), event.getQuantity(), event.getIngestionTimestamp());
        return acc;
    }

    @Override
    public FeatureAccumulator getResult(FeatureAccumulator acc) {
        return acc;
    }

    @Override
    public FeatureAccumulator merge(FeatureAccumulator a, FeatureAccumulator b) {
        return a.merge(b);
    }
}
