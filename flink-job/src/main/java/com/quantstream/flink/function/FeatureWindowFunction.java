package com.quantstream.flink.function;

import com.quantstream.flink.model.FeatureAccumulator;
import com.quantstream.flink.model.FeatureResult;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class FeatureWindowFunction implements WindowFunction<FeatureAccumulator, FeatureResult, String, TimeWindow> {

    @Override
    public void apply(String symbol, TimeWindow window, Iterable<FeatureAccumulator> input, Collector<FeatureResult> out) {
        FeatureAccumulator acc = input.iterator().next();

        if (acc.getCount() == 0) return;

        FeatureResult result = new FeatureResult(
                symbol,
                window.getEnd(),
                acc.getSma(),
                acc.getVwap(),
                acc.getVolatility(),
                acc.getLatestIngestionTimestamp()
        );

        out.collect(result);
    }
}
