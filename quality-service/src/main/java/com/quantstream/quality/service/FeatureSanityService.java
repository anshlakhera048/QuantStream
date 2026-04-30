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
import java.util.concurrent.CopyOnWriteArrayList;

@Service
public class FeatureSanityService {

    private static final Logger log = LoggerFactory.getLogger(FeatureSanityService.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final Counter anomalyCounter;

    @Value("${quality.symbols:BTCUSDT,ETHUSDT,SOLUSDT}")
    private String symbolsConfig;

    @Value("${quality.sma.max:200000}")
    private double smaMax;

    @Value("${quality.sma.min:0.001}")
    private double smaMin;

    private final List<Anomaly> recentAnomalies = new CopyOnWriteArrayList<>();

    public FeatureSanityService(StringRedisTemplate redisTemplate, MeterRegistry registry) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = new ObjectMapper();
        this.anomalyCounter = Counter.builder("quality.anomalies.detected")
                .description("Number of feature quality anomalies detected")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${quality.check.interval:15000}")
    public void runSanityChecks() {
        String[] symbols = symbolsConfig.split(",");
        for (String symbol : symbols) {
            checkSymbolFeatures(symbol.trim());
        }
    }

    private void checkSymbolFeatures(String symbol) {
        try {
            String json = redisTemplate.opsForValue().get("feature:" + symbol);
            if (json == null || json.isBlank()) {
                return;
            }

            JsonNode node = objectMapper.readTree(json);
            double sma = node.has("sma") ? node.get("sma").asDouble() : 0.0;
            double vwap = node.has("vwap") ? node.get("vwap").asDouble() : 0.0;
            double volatility = node.has("volatility") ? node.get("volatility").asDouble() : 0.0;

            // Check: volatility must be >= 0
            if (volatility < 0) {
                reportAnomaly(symbol, "NEGATIVE_VOLATILITY",
                        "Volatility is negative: " + volatility);
            }

            // Check: SMA within expected range
            if (sma < smaMin || sma > smaMax) {
                reportAnomaly(symbol, "SMA_OUT_OF_RANGE",
                        String.format("SMA=%.4f outside [%.4f, %.4f]", sma, smaMin, smaMax));
            }

            // Check: VWAP within expected range
            if (vwap < smaMin || vwap > smaMax) {
                reportAnomaly(symbol, "VWAP_OUT_OF_RANGE",
                        String.format("VWAP=%.4f outside [%.4f, %.4f]", vwap, smaMin, smaMax));
            }

            // Check: SMA and VWAP should not diverge dramatically (>50%)
            if (sma > 0 && vwap > 0) {
                double divergence = Math.abs(sma - vwap) / sma;
                if (divergence > 0.5) {
                    reportAnomaly(symbol, "SMA_VWAP_DIVERGENCE",
                            String.format("SMA/VWAP diverge by %.1f%%: sma=%.4f vwap=%.4f",
                                    divergence * 100, sma, vwap));
                }
            }

            // Check: NaN/Infinity
            if (Double.isNaN(sma) || Double.isInfinite(sma)) {
                reportAnomaly(symbol, "SMA_INVALID", "SMA is NaN or Infinite");
            }
            if (Double.isNaN(volatility) || Double.isInfinite(volatility)) {
                reportAnomaly(symbol, "VOLATILITY_INVALID", "Volatility is NaN or Infinite");
            }

        } catch (Exception e) {
            log.error("Sanity check failed for {}: {}", symbol, e.getMessage());
        }
    }

    private void reportAnomaly(String symbol, String type, String message) {
        Anomaly anomaly = new Anomaly(symbol, type, message, System.currentTimeMillis());
        recentAnomalies.add(anomaly);
        anomalyCounter.increment();
        log.warn("QUALITY ANOMALY [{}] {}: {}", symbol, type, message);

        // Keep only last 500 anomalies
        while (recentAnomalies.size() > 500) {
            recentAnomalies.remove(0);
        }
    }



    public List<Anomaly> getRecentAnomalies() {
        return new ArrayList<>(recentAnomalies);
    }

    public record Anomaly(String symbol, String type, String message, long timestamp) {}
}
