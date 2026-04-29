package com.quantstream.feature.service;

import com.quantstream.feature.model.FeatureVector;
import com.quantstream.feature.model.SignalResponse;
import com.quantstream.feature.strategy.Strategy;
import com.quantstream.feature.strategy.StrategyRegistry;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class SignalService {

    private final FeatureStoreService featureStoreService;
    private final StrategyRegistry strategyRegistry;

    public SignalService(FeatureStoreService featureStoreService, StrategyRegistry strategyRegistry) {
        this.featureStoreService = featureStoreService;
        this.strategyRegistry = strategyRegistry;
    }

    public Optional<SignalResponse> generateSignal(String symbol) {
        return generateSignal(symbol, null);
    }

    public Optional<SignalResponse> generateSignal(String symbol, String strategyName) {
        Optional<FeatureVector> featureOpt = featureStoreService.getLatestFeatures(symbol);

        if (featureOpt.isEmpty()) {
            return Optional.empty();
        }

        FeatureVector feature = featureOpt.get();
        Strategy strategy = (strategyName != null)
                ? strategyRegistry.getStrategy(strategyName)
                : strategyRegistry.getDefaultStrategy();

        if (strategy == null) {
            return Optional.empty();
        }

        return Optional.of(strategy.evaluate(feature));
    }
}
