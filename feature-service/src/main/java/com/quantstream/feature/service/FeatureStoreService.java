package com.quantstream.feature.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.quantstream.feature.model.FeatureVector;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class FeatureStoreService {

    private static final Logger log = LoggerFactory.getLogger(FeatureStoreService.class);
    private static final String KEY_PREFIX = "feature:";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final Timer redisReadTimer;
    private final Counter fallbackCounter;

    // In-memory cache for fallback when Redis is unavailable
    private final ConcurrentHashMap<String, FeatureVector> fallbackCache = new ConcurrentHashMap<>();

    public FeatureStoreService(StringRedisTemplate redisTemplate, MeterRegistry meterRegistry) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = new ObjectMapper();
        this.redisReadTimer = Timer.builder("feature.redis.read.latency")
                .description("Time to read features from Redis")
                .register(meterRegistry);
        this.fallbackCounter = Counter.builder("feature.redis.fallback")
                .description("Number of times fallback cache was used")
                .register(meterRegistry);
    }

    @Retry(name = "redisRetry")
    @CircuitBreaker(name = "redisCircuitBreaker", fallbackMethod = "getLatestFeaturesFallback")
    public Optional<FeatureVector> getLatestFeatures(String symbol) {
        return redisReadTimer.record(() -> {
            String key = KEY_PREFIX + symbol.toUpperCase();
            String json = redisTemplate.opsForValue().get(key);

            if (json == null) {
                log.debug("No features found in Redis for symbol={}", symbol);
                return Optional.<FeatureVector>empty();
            }

            try {
                FeatureVector feature = objectMapper.readValue(json, FeatureVector.class);
                // Update fallback cache on successful read
                fallbackCache.put(symbol.toUpperCase(), feature);
                return Optional.of(feature);
            } catch (Exception e) {
                log.error("Failed to deserialize feature for symbol={}: {}", symbol, e.getMessage());
                return Optional.<FeatureVector>empty();
            }
        });
    }

    /**
     * Fallback when Redis is unavailable: return stale data from in-memory cache.
     */
    @SuppressWarnings("unused")
    private Optional<FeatureVector> getLatestFeaturesFallback(String symbol, Throwable t) {
        log.warn("Redis unavailable for symbol={}, using fallback cache. Error: {}", symbol, t.getMessage());
        fallbackCounter.increment();
        FeatureVector cached = fallbackCache.get(symbol.toUpperCase());
        return Optional.ofNullable(cached);
    }
}
