package com.quantstream.quality.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.Map;

@Service
public class DriftDetectionService {

    private static final Logger log = LoggerFactory.getLogger(DriftDetectionService.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final Counter driftCounter;

    @Value("${quality.symbols:BTCUSDT,ETHUSDT,SOLUSDT}")
    private String symbolsConfig;

    @Value("${quality.drift.window:60}")
    private int windowSize;

    @Value("${quality.drift.threshold:0.05}")
    private double driftThreshold;

    // Rolling window of SMA values per symbol
    private final Map<String, List<Double>> smaHistory = new ConcurrentHashMap<>();
    private final List<DriftEvent> driftEvents = new CopyOnWriteArrayList<>();

    public DriftDetectionService(StringRedisTemplate redisTemplate, MeterRegistry registry) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = new ObjectMapper();
        this.driftCounter = Counter.builder("quality.drift.detected")
                .description("Number of drift events detected")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${quality.drift.interval:5000}")
    public void checkDrift() {
        String[] symbols = symbolsConfig.split(",");
        for (String symbol : symbols) {
            checkSymbolDrift(symbol.trim());
        }
    }

    private void checkSymbolDrift(String symbol) {
        try {
            String json = redisTemplate.opsForValue().get("feature:" + symbol);
            if (json == null || json.isBlank()) return;

            JsonNode node = objectMapper.readTree(json);
            double sma = node.has("sma") ? node.get("sma").asDouble() : 0.0;
            if (sma <= 0) return;

            List<Double> history = smaHistory.computeIfAbsent(symbol, k -> new ArrayList<>());
            history.add(sma);

            // Keep only last N values
            while (history.size() > windowSize) {
                history.remove(0);
            }

            // Need at least half the window for baseline
            if (history.size() < windowSize / 2) return;

            // Compare current value to rolling mean (baseline)
            double baseline = history.stream()
                    .limit(history.size() - 1) // exclude current
                    .mapToDouble(Double::doubleValue)
                    .average()
                    .orElse(sma);

            double deviation = Math.abs(sma - baseline) / baseline;

            if (deviation > driftThreshold) {
                DriftEvent event = new DriftEvent(
                        symbol, sma, baseline, deviation, System.currentTimeMillis());
                driftEvents.add(event);
                driftCounter.increment();
                log.warn("DRIFT DETECTED [{}]: current={} baseline={} deviation={}%",
                        symbol, sma, baseline, deviation * 100);

                // Keep only last 200 drift events
                while (driftEvents.size() > 200) {
                    driftEvents.remove(0);
                }
            }
        } catch (Exception e) {
            log.error("Drift check failed for {}: {}", symbol, e.getMessage());
        }
    }

    public List<DriftEvent> getDriftEvents() {
        return new ArrayList<>(driftEvents);
    }

    public record DriftEvent(String symbol, double currentValue, double baseline,
                             double deviation, long timestamp) {}
}
