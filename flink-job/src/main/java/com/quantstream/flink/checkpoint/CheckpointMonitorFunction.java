package com.quantstream.flink.checkpoint;

import org.apache.flink.runtime.checkpoint.CheckpointStatsListener;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Monitors Flink checkpoint and state metrics by implementing CheckpointedFunction.
 * Exposes metrics via Flink's metric system (reported to Prometheus).
 */
public class CheckpointMonitorFunction<T> extends RichMapFunction<T, T> implements CheckpointedFunction {

    private static final Logger log = LoggerFactory.getLogger(CheckpointMonitorFunction.class);

    private transient Counter checkpointSuccessCount;
    private transient Counter checkpointFailureCount;
    private transient AtomicLong lastCheckpointDurationMs;
    private transient AtomicLong lastCheckpointSize;
    private transient AtomicLong stateSize;
    private transient long checkpointStartTime;
    private transient long eventCount;
    private transient long lastStateLogTime;

    private static final long STATE_LOG_INTERVAL_MS = 30_000; // log state every 30s

    @Override
    public void open(Configuration parameters) {
        checkpointSuccessCount = getRuntimeContext().getMetricGroup()
                .counter("checkpoint_success_total");
        checkpointFailureCount = getRuntimeContext().getMetricGroup()
                .counter("checkpoint_failure_total");

        lastCheckpointDurationMs = new AtomicLong(0);
        lastCheckpointSize = new AtomicLong(0);
        stateSize = new AtomicLong(0);

        getRuntimeContext().getMetricGroup()
                .gauge("checkpoint_duration_ms", (Gauge<Long>) lastCheckpointDurationMs::get);
        getRuntimeContext().getMetricGroup()
                .gauge("checkpoint_state_size_bytes", (Gauge<Long>) lastCheckpointSize::get);
        getRuntimeContext().getMetricGroup()
                .gauge("state_size_estimate_bytes", (Gauge<Long>) stateSize::get);

        lastStateLogTime = System.currentTimeMillis();
        log.info("CheckpointMonitorFunction initialized - metrics registered");
    }

    @Override
    public T map(T value) {
        eventCount++;
        // Estimate state growth (approximate based on event count)
        stateSize.set(eventCount * 64); // rough estimate per event

        long now = System.currentTimeMillis();
        if (now - lastStateLogTime > STATE_LOG_INTERVAL_MS) {
            log.info("State monitor: events_processed={}, estimated_state_size={}KB",
                    eventCount, stateSize.get() / 1024);
            lastStateLogTime = now;
        }
        return value;
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) {
        checkpointStartTime = System.currentTimeMillis();
        long checkpointId = context.getCheckpointId();
        log.info("Checkpoint STARTED: id={}, timestamp={}", checkpointId, context.getCheckpointTimestamp());
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        if (context.isRestored()) {
            log.info("State RESTORED from checkpoint");
            checkpointSuccessCount = null; // will be re-initialized in open()
        }
    }

    /**
     * Called implicitly when checkpoint completes successfully via the notification mechanism.
     * Since Flink doesn't have a direct "checkpoint complete" callback in CheckpointedFunction,
     * we measure duration between snapshotState calls.
     */
    public void notifyCheckpointComplete(long checkpointId) {
        long duration = System.currentTimeMillis() - checkpointStartTime;
        lastCheckpointDurationMs.set(duration);
        if (checkpointSuccessCount != null) {
            checkpointSuccessCount.inc();
        }
        log.info("Checkpoint COMPLETED: id={}, duration={}ms", checkpointId, duration);
    }

    public void notifyCheckpointAborted(long checkpointId) {
        if (checkpointFailureCount != null) {
            checkpointFailureCount.inc();
        }
        log.warn("Checkpoint ABORTED: id={}", checkpointId);
    }
}
