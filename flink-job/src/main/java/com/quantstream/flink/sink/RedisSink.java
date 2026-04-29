package com.quantstream.flink.sink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.quantstream.flink.model.FeatureResult;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Async Redis sink using Lettuce with micro-batching and time-based flush.
 */
public class RedisSink extends RichSinkFunction<FeatureResult> {

    private static final Logger log = LoggerFactory.getLogger(RedisSink.class);
    private static final int BATCH_SIZE = 50;
    private static final long FLUSH_INTERVAL_MS = 1000;

    private final String host;
    private final int port;

    private transient RedisClient redisClient;
    private transient StatefulRedisConnection<String, String> connection;
    private transient RedisAsyncCommands<String, String> asyncCommands;
    private transient ObjectMapper objectMapper;
    private transient List<FeatureResult> buffer;
    private transient long lastFlushTime;
    private transient Counter writeCounter;
    private transient Counter errorCounter;

    public RedisSink(String host, int port) {
        this.host = host;
        this.port = port;
    }

    @Override
    public void open(Configuration parameters) {
        RedisURI uri = RedisURI.builder()
                .withHost(host)
                .withPort(port)
                .withTimeout(Duration.ofSeconds(5))
                .build();
        redisClient = RedisClient.create(uri);
        connection = redisClient.connect();
        asyncCommands = connection.async();
        asyncCommands.setAutoFlushCommands(false);

        objectMapper = new ObjectMapper();
        buffer = new ArrayList<>();
        lastFlushTime = System.currentTimeMillis();

        // Register Flink metrics
        writeCounter = getRuntimeContext().getMetricGroup().counter("redis_writes_total");
        errorCounter = getRuntimeContext().getMetricGroup().counter("redis_write_errors_total");
        getRuntimeContext().getMetricGroup().gauge("redis_buffer_size", (Gauge<Integer>) () -> buffer.size());
    }

    @Override
    public void invoke(FeatureResult value, Context context) {
        buffer.add(value);

        long now = System.currentTimeMillis();
        if (buffer.size() >= BATCH_SIZE || (now - lastFlushTime) >= FLUSH_INTERVAL_MS) {
            flush();
        }
    }

    private void flush() {
        if (buffer.isEmpty()) return;

        int maxRetries = 3;
        long retryDelayMs = 200;

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                List<RedisFuture<?>> futures = new ArrayList<>(buffer.size());
                for (FeatureResult feature : buffer) {
                    String key = "feature:" + feature.getSymbol();
                    String json = objectMapper.writeValueAsString(feature);
                    futures.add(asyncCommands.setex(key, 300, json));
                }
                // Flush all commands at once (pipelining)
                asyncCommands.flushCommands();

                // Await completion with timeout
                for (RedisFuture<?> future : futures) {
                    future.get(3, TimeUnit.SECONDS);
                }

                writeCounter.inc(buffer.size());
                log.debug("Flushed {} features to Redis", buffer.size());
                buffer.clear();
                lastFlushTime = System.currentTimeMillis();
                return; // Success
            } catch (Exception e) {
                if (attempt == maxRetries) {
                    errorCounter.inc(buffer.size());
                    log.error("Failed to write batch to Redis after {} retries: {}", maxRetries, e.getMessage());
                    buffer.clear();
                    lastFlushTime = System.currentTimeMillis();
                } else {
                    log.warn("Redis write attempt {} failed, retrying in {}ms: {}", attempt, retryDelayMs, e.getMessage());
                    try {
                        Thread.sleep(retryDelayMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    retryDelayMs *= 2; // Exponential backoff
                    reconnectRedis();
                }
            }
        }
    }

    private void reconnectRedis() {
        try {
            if (connection != null && connection.isOpen()) {
                return; // Connection still active
            }
            RedisURI uri = RedisURI.builder()
                    .withHost(host)
                    .withPort(port)
                    .withTimeout(Duration.ofSeconds(5))
                    .build();
            if (redisClient != null) {
                connection = redisClient.connect();
                asyncCommands = connection.async();
                asyncCommands.setAutoFlushCommands(false);
                log.info("Reconnected to Redis");
            }
        } catch (Exception e) {
            log.error("Failed to reconnect to Redis: {}", e.getMessage());
        }
    }

    @Override
    public void close() {
        flush();
        if (connection != null) {
            connection.close();
        }
        if (redisClient != null) {
            redisClient.shutdown();
        }
    }
}
