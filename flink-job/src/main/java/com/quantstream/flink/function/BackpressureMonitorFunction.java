package com.quantstream.flink.function;

import com.quantstream.flink.model.TickEvent;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Gauge;

/**
 * Tracks watermark lag (difference between wall clock and current event time)
 * and processing delay metrics for backpressure monitoring.
 */
public class BackpressureMonitorFunction extends RichMapFunction<TickEvent, TickEvent> {

    private transient volatile long watermarkLagMs;
    private transient volatile long processingDelayMs;
    private transient volatile long lastProcessedTimestamp;

    @Override
    public void open(Configuration parameters) {
        getRuntimeContext().getMetricGroup().gauge("watermark_lag_ms",
                (Gauge<Long>) () -> watermarkLagMs);
        getRuntimeContext().getMetricGroup().gauge("processing_delay_ms",
                (Gauge<Long>) () -> processingDelayMs);
    }

    @Override
    public TickEvent map(TickEvent event) {
        long now = System.currentTimeMillis();
        watermarkLagMs = now - event.getEventTime();

        if (lastProcessedTimestamp > 0) {
            processingDelayMs = now - lastProcessedTimestamp;
        }
        lastProcessedTimestamp = now;

        return event;
    }
}
