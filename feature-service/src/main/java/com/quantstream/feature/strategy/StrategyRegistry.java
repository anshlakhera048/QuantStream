package com.quantstream.feature.strategy;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Registry for available trading strategies.
 * Strategies are auto-discovered via Spring component scanning.
 */
@Component
public class StrategyRegistry {

    private final Map<String, Strategy> strategies;
    private final String defaultStrategyName;

    public StrategyRegistry(List<Strategy> strategyList,
                            @Value("${feature.signal.strategy:MEAN_REVERSION}") String defaultStrategyName) {
        this.strategies = strategyList.stream()
                .collect(Collectors.toMap(Strategy::getName, Function.identity()));
        this.defaultStrategyName = defaultStrategyName;
    }

    public Strategy getStrategy(String name) {
        return strategies.get(name.toUpperCase());
    }

    public Strategy getDefaultStrategy() {
        return strategies.getOrDefault(defaultStrategyName, strategies.values().iterator().next());
    }

    public Map<String, Strategy> getAllStrategies() {
        return strategies;
    }
}
