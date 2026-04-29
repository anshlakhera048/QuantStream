package com.quantstream.loadgen.service;

import com.quantstream.loadgen.config.LoadGenConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Generates synthetic tick events at a configurable rate and pushes to Kafka.
 * Supports burst mode for stress testing.
 */
@Service
public class TickGenerator {

    private static final Logger log = LoggerFactory.getLogger(TickGenerator.class);

    private final KafkaTemplate<String, GenericRecord> kafkaTemplate;
    private final LoadGenConfig config;
    private final Counter eventsGenerated;
    private final Counter sendErrors;
    private final Timer sendLatency;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong totalGenerated = new AtomicLong(0);
    private final Schema tickSchema;

    // Base prices for synthetic data
    private static final double BTCUSDT_BASE = 64000.0;
    private static final double ETHUSDT_BASE = 3200.0;
    private static final double SOLUSDT_BASE = 150.0;

    private volatile Thread generatorThread;

    public TickGenerator(KafkaTemplate<String, GenericRecord> kafkaTemplate,
                         LoadGenConfig config,
                         MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.config = config;
        this.eventsGenerated = Counter.builder("loadgen.events.generated")
                .description("Total synthetic events generated")
                .register(meterRegistry);
        this.sendErrors = Counter.builder("loadgen.events.errors")
                .description("Kafka send errors")
                .register(meterRegistry);
        this.sendLatency = Timer.builder("loadgen.send.latency")
                .description("Kafka send latency")
                .register(meterRegistry);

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
                {"name": "ingestion_timestamp", "type": "long"}
              ]
            }
            """;
        this.tickSchema = new Schema.Parser().parse(schemaJson);
    }

    public void start() {
        if (running.compareAndSet(false, true)) {
            generatorThread = new Thread(this::generateLoop, "tick-generator");
            generatorThread.setDaemon(true);
            generatorThread.start();
            log.info("Load generator started: rate={}/s, burst={}, symbols={}",
                    config.getRatePerSecond(), config.isBurstMode(), config.getSymbols());
        }
    }

    public void stop() {
        if (running.compareAndSet(true, false)) {
            if (generatorThread != null) {
                generatorThread.interrupt();
            }
            log.info("Load generator stopped. Total events: {}", totalGenerated.get());
        }
    }

    public boolean isRunning() {
        return running.get();
    }

    public long getTotalGenerated() {
        return totalGenerated.get();
    }

    private void generateLoop() {
        List<String> symbols = config.getSymbols();
        long burstStart = 0;
        boolean inBurst = false;

        while (running.get()) {
            try {
                int currentRate = config.getRatePerSecond();

                // Burst mode logic
                if (config.isBurstMode()) {
                    long now = System.currentTimeMillis();
                    if (!inBurst && (now - burstStart) > config.getBurstIntervalSeconds() * 1000L) {
                        inBurst = true;
                        burstStart = now;
                        log.info("Burst mode activated: {}x rate for {}s",
                                config.getBurstMultiplier(), config.getBurstDurationSeconds());
                    }
                    if (inBurst) {
                        currentRate = config.getRatePerSecond() * config.getBurstMultiplier();
                        if ((now - burstStart) > config.getBurstDurationSeconds() * 1000L) {
                            inBurst = false;
                            log.info("Burst mode deactivated, returning to normal rate");
                        }
                    }
                }

                // Generate batch
                long intervalNanos = 1_000_000_000L / currentRate;
                long batchStart = System.nanoTime();

                for (int i = 0; i < currentRate && running.get(); i++) {
                    String symbol = symbols.get(i % symbols.size());
                    GenericRecord tick = generateTick(symbol);

                    sendLatency.record(() -> {
                        kafkaTemplate.send(new ProducerRecord<>(config.getKafkaTopic(), symbol, tick))
                                .whenComplete((result, ex) -> {
                                    if (ex != null) {
                                        sendErrors.increment();
                                    }
                                });
                    });

                    eventsGenerated.increment();
                    totalGenerated.incrementAndGet();

                    // Rate limiting within the second
                    long elapsed = System.nanoTime() - batchStart;
                    long expectedElapsed = (long) (i + 1) * intervalNanos;
                    long sleepNanos = expectedElapsed - elapsed;
                    if (sleepNanos > 1_000_000) { // Only sleep if > 1ms
                        Thread.sleep(sleepNanos / 1_000_000, (int) (sleepNanos % 1_000_000));
                    }
                }

                // Fill remaining second if we finished early
                long elapsed = System.nanoTime() - batchStart;
                long remaining = 1_000_000_000L - elapsed;
                if (remaining > 1_000_000) {
                    Thread.sleep(remaining / 1_000_000);
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Error in generation loop: {}", e.getMessage());
                sendErrors.increment();
            }
        }
    }

    private GenericRecord generateTick(String symbol) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        double basePrice = getBasePrice(symbol);
        // Random walk: ±0.1% variation
        double price = basePrice * (1.0 + random.nextGaussian() * 0.001);
        double quantity = random.nextDouble(0.001, 10.0);

        GenericRecord tick = new GenericData.Record(tickSchema);
        tick.put("symbol", symbol);
        tick.put("price", price);
        tick.put("quantity", quantity);
        tick.put("event_time", System.currentTimeMillis());
        tick.put("ingestion_timestamp", System.currentTimeMillis());
        return tick;
    }

    private double getBasePrice(String symbol) {
        return switch (symbol.toUpperCase()) {
            case "BTCUSDT" -> BTCUSDT_BASE;
            case "ETHUSDT" -> ETHUSDT_BASE;
            case "SOLUSDT" -> SOLUSDT_BASE;
            default -> 100.0;
        };
    }
}
