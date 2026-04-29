package com.quantstream.validation.model;

public class FeatureSnapshot {

    private String symbol;
    private long timestamp;
    private double sma;
    private double vwap;
    private double volatility;
    private String source; // "redis" or "clickhouse"

    public FeatureSnapshot() {}

    public FeatureSnapshot(String symbol, long timestamp, double sma, double vwap, double volatility, String source) {
        this.symbol = symbol;
        this.timestamp = timestamp;
        this.sma = sma;
        this.vwap = vwap;
        this.volatility = volatility;
        this.source = source;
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
    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }
}
