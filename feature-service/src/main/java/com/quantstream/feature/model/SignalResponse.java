package com.quantstream.feature.model;

public class SignalResponse {

    private String symbol;
    private String signal;
    private double currentPrice;
    private double sma;
    private double volatility;
    private double upperBand;
    private double lowerBand;
    private double kFactor;
    private String strategy;

    public SignalResponse() {}

    public String getSymbol() { return symbol; }
    public void setSymbol(String symbol) { this.symbol = symbol; }
    public String getSignal() { return signal; }
    public void setSignal(String signal) { this.signal = signal; }
    public double getCurrentPrice() { return currentPrice; }
    public void setCurrentPrice(double currentPrice) { this.currentPrice = currentPrice; }
    public double getSma() { return sma; }
    public void setSma(double sma) { this.sma = sma; }
    public double getVolatility() { return volatility; }
    public void setVolatility(double volatility) { this.volatility = volatility; }
    public double getUpperBand() { return upperBand; }
    public void setUpperBand(double upperBand) { this.upperBand = upperBand; }
    public double getLowerBand() { return lowerBand; }
    public void setLowerBand(double lowerBand) { this.lowerBand = lowerBand; }
    public double getkFactor() { return kFactor; }
    public void setkFactor(double kFactor) { this.kFactor = kFactor; }
    public String getStrategy() { return strategy; }
    public void setStrategy(String strategy) { this.strategy = strategy; }
}
