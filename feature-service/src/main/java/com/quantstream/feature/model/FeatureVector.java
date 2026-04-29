package com.quantstream.feature.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public class FeatureVector {

    private String symbol;
    private long timestamp;
    private double sma;
    private double vwap;
    private double volatility;
    private long ingestionTimestamp;

    public FeatureVector() {}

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

    /**
     * End-to-end latency: now - ingestion_timestamp.
     * Returns -1 if ingestion_timestamp is not set.
     */
    public long getEndToEndLatencyMs() {
        return ingestionTimestamp > 0 ? System.currentTimeMillis() - ingestionTimestamp : -1;
    }
}
