package com.quantstream.validation.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.quantstream.validation.model.FeatureSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class RedisFeatureReader {

    private static final Logger log = LoggerFactory.getLogger(RedisFeatureReader.class);
    private static final String KEY_PREFIX = "feature:";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public RedisFeatureReader(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = new ObjectMapper();
    }

    public Optional<FeatureSnapshot> getLatest(String symbol) {
        String key = KEY_PREFIX + symbol.toUpperCase();
        String json = redisTemplate.opsForValue().get(key);

        if (json == null) {
            return Optional.empty();
        }

        try {
            var node = objectMapper.readTree(json);
            FeatureSnapshot snapshot = new FeatureSnapshot(
                    symbol.toUpperCase(),
                    node.get("timestamp").asLong(),
                    node.get("sma").asDouble(),
                    node.get("vwap").asDouble(),
                    node.get("volatility").asDouble(),
                    "redis"
            );
            return Optional.of(snapshot);
        } catch (Exception e) {
            log.error("Failed to parse Redis feature for {}: {}", symbol, e.getMessage());
            return Optional.empty();
        }
    }
}
