package com.quantstream.ingestion.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.quantstream.ingestion.config.BinanceConfig;
import com.quantstream.ingestion.model.BinanceTradeEvent;
import com.quantstream.ingestion.producer.TickProducer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

@Component
public class BinanceWebSocketClient {

    private static final Logger log = LoggerFactory.getLogger(BinanceWebSocketClient.class);

    private final BinanceConfig config;
    private final TickProducer tickProducer;
    private final ObjectMapper objectMapper;
    private final Counter parseErrorCounter;
    private final ScheduledExecutorService reconnectExecutor;
    private final AtomicInteger reconnectAttempts = new AtomicInteger(0);

    private WebSocketClient wsClient;
    private volatile boolean running = true;
    private Schema tickSchema;

    public BinanceWebSocketClient(BinanceConfig config, TickProducer tickProducer,
                                   MeterRegistry meterRegistry) {
        this.config = config;
        this.tickProducer = tickProducer;
        this.objectMapper = new ObjectMapper();
        this.parseErrorCounter = Counter.builder("ingestion.parse.errors").register(meterRegistry);
        this.reconnectExecutor = Executors.newSingleThreadScheduledExecutor();
        initSchema();
    }

    private void initSchema() {
        try {
            tickSchema = new Schema.Parser().parse(
                    getClass().getResourceAsStream("/avro/tick.avsc") != null
                            ? getClass().getResourceAsStream("/avro/tick.avsc")
                            : getClass().getClassLoader().getResourceAsStream("avro/tick.avsc")
            );
        } catch (Exception e) {
            // Fallback: define schema inline
            String schemaJson = """
                {
                  "type": "record",
                  "name": "Tick",
                  "namespace": "com.quantstream.schema",
                  "fields": [
                    {"name": "symbol", "type": "string"},
                    {"name": "price", "type": "double"},
                    {"name": "quantity", "type": "double"},
                    {"name": "event_time", "type": "long"},
                    {"name": "ingestion_timestamp", "type": ["null", "long"], "default": null}
                  ]
                }
                """;
            tickSchema = new Schema.Parser().parse(schemaJson);
        }
    }

    @PostConstruct
    public void connect() {
        String streams = config.getSymbols().stream()
                .map(s -> s.toLowerCase() + "@trade")
                .collect(Collectors.joining("/"));
        String wsUrl = config.getWsUrl() + "/" + streams;

        log.info("Connecting to Binance WebSocket: {}", wsUrl);

        try {
            wsClient = new WebSocketClient(new URI(wsUrl)) {
                @Override
                public void onOpen(ServerHandshake handshake) {
                    log.info("WebSocket connected to Binance");
                    reconnectAttempts.set(0);
                }

                @Override
                public void onMessage(String message) {
                    handleMessage(message);
                }

                @Override
                public void onClose(int code, String reason, boolean remote) {
                    log.warn("WebSocket closed: code={}, reason={}, remote={}", code, reason, remote);
                    if (running) {
                        scheduleReconnect();
                    }
                }

                @Override
                public void onError(Exception ex) {
                    log.error("WebSocket error: {}", ex.getMessage());
                }
            };
            wsClient.connect();
        } catch (Exception e) {
            log.error("Failed to create WebSocket client: {}", e.getMessage());
            scheduleReconnect();
        }
    }

    private void handleMessage(String message) {
        try {
            BinanceTradeEvent event = objectMapper.readValue(message, BinanceTradeEvent.class);

            if (event.getSymbol() == null || event.getPrice() == null) {
                log.warn("Malformed message, sending to DLQ");
                parseErrorCounter.increment();
                tickProducer.sendToDlq("unknown", null);
                return;
            }

            GenericRecord tick = new GenericData.Record(tickSchema);
            tick.put("symbol", event.getSymbol().toUpperCase());
            tick.put("price", Double.parseDouble(event.getPrice()));
            tick.put("quantity", Double.parseDouble(event.getQuantity()));
            tick.put("event_time", event.getTradeTime());
            tick.put("ingestion_timestamp", System.currentTimeMillis());

            tickProducer.send(event.getSymbol().toUpperCase(), tick);

        } catch (Exception e) {
            log.error("Error parsing message: {}", e.getMessage());
            parseErrorCounter.increment();
            tickProducer.sendToDlq("parse-error", null);
        }
    }

    private void scheduleReconnect() {
        int attempts = reconnectAttempts.incrementAndGet();
        if (attempts > config.getMaxReconnectAttempts()) {
            log.error("Max reconnect attempts ({}) reached. Giving up.", config.getMaxReconnectAttempts());
            return;
        }

        long delay = config.getReconnectDelayMs() * (long) Math.pow(2, Math.min(attempts - 1, 5));
        log.info("Scheduling reconnect attempt {} in {}ms", attempts, delay);

        reconnectExecutor.schedule(this::connect, delay, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    public void shutdown() {
        running = false;
        reconnectExecutor.shutdown();
        if (wsClient != null) {
            wsClient.close();
        }
        log.info("WebSocket client shut down");
    }
}
