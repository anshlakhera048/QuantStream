package com.quantstream.validation.service;

import com.quantstream.validation.config.ValidationConfig;
import com.quantstream.validation.model.FeatureSnapshot;
import com.quantstream.validation.model.ValidationResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Periodically compares features from Redis (online store) vs ClickHouse (offline store).
 * Reports mismatches as metrics and logs.
 */
@Service
public class ConsistencyValidator {

    private static final Logger log = LoggerFactory.getLogger(ConsistencyValidator.class);

    private final RedisFeatureReader redisReader;
    private final ClickHouseFeatureReader clickHouseReader;
    private final ValidationConfig config;
    private final Counter consistentCounter;
    private final Counter inconsistentCounter;
    private final Counter missingRedisCounter;
    private final Counter missingClickHouseCounter;
    private final Deque<ValidationResult> recentResults = new ConcurrentLinkedDeque<>();

    public ConsistencyValidator(RedisFeatureReader redisReader,
                                ClickHouseFeatureReader clickHouseReader,
                                ValidationConfig config,
                                MeterRegistry meterRegistry) {
        this.redisReader = redisReader;
        this.clickHouseReader = clickHouseReader;
        this.config = config;

        this.consistentCounter = Counter.builder("validation.checks")
                .tag("result", "consistent")
                .register(meterRegistry);
        this.inconsistentCounter = Counter.builder("validation.checks")
                .tag("result", "inconsistent")
                .register(meterRegistry);
        this.missingRedisCounter = Counter.builder("validation.missing")
                .tag("source", "redis")
                .register(meterRegistry);
        this.missingClickHouseCounter = Counter.builder("validation.missing")
                .tag("source", "clickhouse")
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${validation.schedule.interval-seconds:30}000")
    public void validate() {
        for (String symbol : config.getSymbols()) {
            validateSymbol(symbol);
        }
    }

    private void validateSymbol(String symbol) {
        Optional<FeatureSnapshot> redisOpt = redisReader.getLatest(symbol);
        Optional<FeatureSnapshot> chOpt = clickHouseReader.getLatest(symbol);

        if (redisOpt.isEmpty()) {
            missingRedisCounter.increment();
            log.debug("No Redis feature found for {}", symbol);
            return;
        }
        if (chOpt.isEmpty()) {
            missingClickHouseCounter.increment();
            log.debug("No ClickHouse feature found for {}", symbol);
            return;
        }

        FeatureSnapshot redis = redisOpt.get();
        FeatureSnapshot ch = chOpt.get();

        ValidationResult result = new ValidationResult();
        result.setSymbol(symbol);
        result.setTimestamp(System.currentTimeMillis());
        result.setRedis(redis);
        result.setClickhouse(ch);

        double smaDiff = Math.abs(redis.getSma() - ch.getSma());
        double vwapDiff = Math.abs(redis.getVwap() - ch.getVwap());
        double volDiff = Math.abs(redis.getVolatility() - ch.getVolatility());

        result.setSmaDiff(smaDiff);
        result.setVwapDiff(vwapDiff);
        result.setVolatilityDiff(volDiff);

        boolean consistent = isWithinTolerance(smaDiff, redis.getSma())
                && isWithinTolerance(vwapDiff, redis.getVwap())
                && isWithinTolerance(volDiff, redis.getVolatility());

        result.setConsistent(consistent);

        if (consistent) {
            consistentCounter.increment();
            log.debug("Validation PASS for {}: smaDiff={}, vwapDiff={}, volDiff={}",
                    symbol, smaDiff, vwapDiff, volDiff);
        } else {
            inconsistentCounter.increment();
            log.error("Validation FAIL for {}: smaDiff={}, vwapDiff={}, volDiff={} | Redis ts={} CH ts={}",
                    symbol, smaDiff, vwapDiff, volDiff, redis.getTimestamp(), ch.getTimestamp());
        }

        // Keep last 100 results
        recentResults.addFirst(result);
        while (recentResults.size() > 100) {
            recentResults.removeLast();
        }
    }

    private boolean isWithinTolerance(double diff, double referenceValue) {
        double absTolerance = config.getTolerance().getAbsolute();
        double relTolerance = config.getTolerance().getRelative();

        if (diff <= absTolerance) return true;
        if (referenceValue != 0 && (diff / Math.abs(referenceValue)) <= relTolerance) return true;
        return false;
    }

    public List<ValidationResult> getRecentResults() {
        return new ArrayList<>(recentResults);
    }
}
