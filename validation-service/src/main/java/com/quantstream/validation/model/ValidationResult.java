package com.quantstream.validation.model;

public class ValidationResult {

    private String symbol;
    private long timestamp;
    private boolean consistent;
    private double smaDiff;
    private double vwapDiff;
    private double volatilityDiff;
    private FeatureSnapshot redis;
    private FeatureSnapshot clickhouse;

    public ValidationResult() {}

    public String getSymbol() { return symbol; }
    public void setSymbol(String symbol) { this.symbol = symbol; }
    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
    public boolean isConsistent() { return consistent; }
    public void setConsistent(boolean consistent) { this.consistent = consistent; }
    public double getSmaDiff() { return smaDiff; }
    public void setSmaDiff(double smaDiff) { this.smaDiff = smaDiff; }
    public double getVwapDiff() { return vwapDiff; }
    public void setVwapDiff(double vwapDiff) { this.vwapDiff = vwapDiff; }
    public double getVolatilityDiff() { return volatilityDiff; }
    public void setVolatilityDiff(double volatilityDiff) { this.volatilityDiff = volatilityDiff; }
    public FeatureSnapshot getRedis() { return redis; }
    public void setRedis(FeatureSnapshot redis) { this.redis = redis; }
    public FeatureSnapshot getClickhouse() { return clickhouse; }
    public void setClickhouse(FeatureSnapshot clickhouse) { this.clickhouse = clickhouse; }
}
