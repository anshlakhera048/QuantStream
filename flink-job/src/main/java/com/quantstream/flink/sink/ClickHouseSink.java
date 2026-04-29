package com.quantstream.flink.sink;

import com.quantstream.flink.model.FeatureResult;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;

/**
 * ClickHouse sink with batch inserts. Flushes on batch size OR time interval.
 */
public class ClickHouseSink extends RichSinkFunction<FeatureResult> {

    private static final Logger log = LoggerFactory.getLogger(ClickHouseSink.class);
    private static final int BATCH_SIZE = 100;
    private static final long FLUSH_INTERVAL_MS = 5000;
    private static final String INSERT_SQL =
            "INSERT INTO quantstream.features (symbol, timestamp, sma, vwap, volatility) VALUES (?, ?, ?, ?, ?)";

    private final String jdbcUrl;

    private transient Connection connection;
    private transient List<FeatureResult> batch;
    private transient long lastFlushTime;
    private transient Counter writeCounter;
    private transient Counter errorCounter;

    public ClickHouseSink(String jdbcUrl) {
        this.jdbcUrl = jdbcUrl;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        connection = DriverManager.getConnection(jdbcUrl);
        batch = new ArrayList<>();
        lastFlushTime = System.currentTimeMillis();

        // Register Flink metrics
        writeCounter = getRuntimeContext().getMetricGroup().counter("clickhouse_writes_total");
        errorCounter = getRuntimeContext().getMetricGroup().counter("clickhouse_write_errors_total");
        getRuntimeContext().getMetricGroup().gauge("clickhouse_buffer_size", (Gauge<Integer>) () -> batch.size());

        log.info("ClickHouse sink connected to {}", jdbcUrl);
    }

    @Override
    public void invoke(FeatureResult value, Context context) throws Exception {
        batch.add(value);

        long now = System.currentTimeMillis();
        if (batch.size() >= BATCH_SIZE || (now - lastFlushTime) >= FLUSH_INTERVAL_MS) {
            flush();
        }
    }

    private void flush() throws Exception {
        if (batch.isEmpty()) return;

        int maxRetries = 3;
        long retryDelayMs = 500;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                if (connection == null || connection.isClosed()) {
                    reconnect();
                }
                try (PreparedStatement stmt = connection.prepareStatement(INSERT_SQL)) {
                    for (FeatureResult feature : batch) {
                        stmt.setString(1, feature.getSymbol());
                        stmt.setTimestamp(2, new Timestamp(feature.getTimestamp()));
                        stmt.setDouble(3, feature.getSma());
                        stmt.setDouble(4, feature.getVwap());
                        stmt.setDouble(5, feature.getVolatility());
                        stmt.addBatch();
                    }
                    stmt.executeBatch();
                    writeCounter.inc(batch.size());
                    log.debug("Flushed {} records to ClickHouse", batch.size());
                }
                batch.clear();
                lastFlushTime = System.currentTimeMillis();
                return; // Success
            } catch (Exception e) {
                if (attempt == maxRetries) {
                    errorCounter.inc(batch.size());
                    log.error("Failed to write batch to ClickHouse after {} retries: {}", maxRetries, e.getMessage());
                    batch.clear();
                    lastFlushTime = System.currentTimeMillis();
                } else {
                    log.warn("ClickHouse write attempt {} failed, retrying in {}ms: {}", attempt, retryDelayMs, e.getMessage());
                    try {
                        Thread.sleep(retryDelayMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                    retryDelayMs *= 2;
                    reconnect();
                }
            }
        }
    }

    private void reconnect() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
            connection = DriverManager.getConnection(jdbcUrl);
            log.info("Reconnected to ClickHouse");
        } catch (Exception e) {
            log.error("Failed to reconnect to ClickHouse: {}", e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        flush();
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }
}
