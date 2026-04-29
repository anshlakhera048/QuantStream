package com.quantstream.feature.strategy;

import com.quantstream.feature.model.FeatureVector;
import com.quantstream.feature.model.SignalResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Mean reversion strategy: generates BUY/SELL/HOLD based on Bollinger Band logic.
 * price > SMA + k*volatility → SELL
 * price < SMA - k*volatility → BUY
 * else → HOLD
 */
@Component
public class MeanReversionStrategy implements Strategy {

    private final double kFactor;

    public MeanReversionStrategy(@Value("${feature.signal.k-factor:2.0}") double kFactor) {
        this.kFactor = kFactor;
    }

    @Override
    public String getName() {
        return "MEAN_REVERSION";
    }

    @Override
    public SignalResponse evaluate(FeatureVector features) {
        double price = features.getVwap();
        double sma = features.getSma();
        double volatility = features.getVolatility();

        double upperBand = sma + kFactor * volatility;
        double lowerBand = sma - kFactor * volatility;

        String signal;
        if (price > upperBand) {
            signal = "SELL";
        } else if (price < lowerBand) {
            signal = "BUY";
        } else {
            signal = "HOLD";
        }

        SignalResponse response = new SignalResponse();
        response.setSymbol(features.getSymbol());
        response.setSignal(signal);
        response.setCurrentPrice(price);
        response.setSma(sma);
        response.setVolatility(volatility);
        response.setUpperBand(upperBand);
        response.setLowerBand(lowerBand);
        response.setkFactor(kFactor);
        response.setStrategy(getName());
        return response;
    }
}
