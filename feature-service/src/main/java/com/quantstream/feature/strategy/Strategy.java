package com.quantstream.feature.strategy;

import com.quantstream.feature.model.FeatureVector;
import com.quantstream.feature.model.SignalResponse;

/**
 * Strategy abstraction for generating trading signals from computed features.
 */
public interface Strategy {

    /**
     * Evaluate the feature vector and produce a trading signal.
     */
    SignalResponse evaluate(FeatureVector features);

    /**
     * Strategy name for identification and routing.
     */
    String getName();
}
