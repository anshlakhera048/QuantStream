package com.quantstream.flink.function;

import com.quantstream.flink.model.TickEvent;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MeterView;

/**
 * Passthrough map function that registers throughput, event latency, and
 * ingestion-to-processing latency metrics.
 */
public class MetricsMapFunction extends RichMapFunction<TickEvent, TickEvent> {

    private transient Counter eventsProcessed;
    private transient volatile long lastEventLatencyMs;
    private transient volatile long lastProcessingLatencyMs;

    @Override
    public void open(Configuration parameters) {
        eventsProcessed = getRuntimeContext().getMetricGroup().counter("events_processed_total");
        getRuntimeContext().getMetricGroup().meter("events_per_second", new MeterView(eventsProcessed));
        getRuntimeContext().getMetricGroup().gauge("last_event_latency_ms",
                (Gauge<Long>) () -> lastEventLatencyMs);
        getRuntimeContext().getMetricGroup().gauge("ingestion_to_processing_latency_ms",
                (Gauge<Long>) () -> lastProcessingLatencyMs);
    }

    @Override
    public TickEvent map(TickEvent event) {
        eventsProcessed.inc();
        long now = System.currentTimeMillis();
        lastEventLatencyMs = now - event.getEventTime();
        if (event.getIngestionTimestamp() > 0) {
            lastProcessingLatencyMs = now - event.getIngestionTimestamp();
        }
        return event;
    }
}
