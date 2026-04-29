package com.quantstream.feature.strategy;

import com.quantstream.feature.model.FeatureVector;
import com.quantstream.feature.model.SignalResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Momentum strategy: generates signals based on price momentum relative to SMA.
 * If VWAP > SMA and volatility is rising → BUY (trend following)
 * If VWAP < SMA and volatility is rising → SELL
 * else → HOLD
 *
 * Uses a momentum threshold (percentage above/below SMA) to filter noise.
 */
@Component
public class MomentumStrategy implements Strategy {

    private final double momentumThreshold;

    public MomentumStrategy(@Value("${feature.signal.momentum-threshold:0.002}") double momentumThreshold) {
        this.momentumThreshold = momentumThreshold;
    }

    @Override
    public String getName() {
        return "MOMENTUM";
    }

    @Override
    public SignalResponse evaluate(FeatureVector features) {
        double price = features.getVwap();
        double sma = features.getSma();
        double volatility = features.getVolatility();

        // Momentum = (price - sma) / sma
        double momentum = sma > 0 ? (price - sma) / sma : 0.0;

        String signal;
        if (momentum > momentumThreshold && volatility > 0) {
            signal = "BUY"; // Strong upward momentum, trend follow
        } else if (momentum < -momentumThreshold && volatility > 0) {
            signal = "SELL"; // Strong downward momentum, trend follow
        } else {
            signal = "HOLD";
        }

        SignalResponse response = new SignalResponse();
        response.setSymbol(features.getSymbol());
        response.setSignal(signal);
        response.setCurrentPrice(price);
        response.setSma(sma);
        response.setVolatility(volatility);
        response.setUpperBand(sma * (1 + momentumThreshold));
        response.setLowerBand(sma * (1 - momentumThreshold));
        response.setkFactor(momentumThreshold);
        response.setStrategy(getName());
        return response;
    }
}
