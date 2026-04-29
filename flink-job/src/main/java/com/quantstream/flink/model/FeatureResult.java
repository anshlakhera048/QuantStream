package com.quantstream.flink.model;

import java.io.Serializable;

public class FeatureResult implements Serializable {

    private String symbol;
    private long timestamp;
    private double sma;
    private double vwap;
    private double volatility;
    private long ingestionTimestamp;

    public FeatureResult() {}

    public FeatureResult(String symbol, long timestamp, double sma, double vwap, double volatility) {
        this(symbol, timestamp, sma, vwap, volatility, 0L);
    }

    public FeatureResult(String symbol, long timestamp, double sma, double vwap, double volatility, long ingestionTimestamp) {
        this.symbol = symbol;
        this.timestamp = timestamp;
        this.sma = sma;
        this.vwap = vwap;
        this.volatility = volatility;
        this.ingestionTimestamp = ingestionTimestamp;
    }

    public String getSymbol() { return symbol; }
    public void setSymbol(String symbol) { this.symbol = symbol; }
    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
    public double getSma() { return sma; }
    public void setSma(double sma) { this.sma = sma; }
    public double getVwap() { return vwap; }
    public void setVwap(double vwap) { this.vwap = vwap; }
    public double getVolatility() { return volatility; }
    public void setVolatility(double volatility) { this.volatility = volatility; }
    public long getIngestionTimestamp() { return ingestionTimestamp; }
    public void setIngestionTimestamp(long ingestionTimestamp) { this.ingestionTimestamp = ingestionTimestamp; }
}
