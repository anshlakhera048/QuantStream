package com.quantstream.flink.model;

import java.io.Serializable;

/**
 * Accumulator for incremental aggregation of tick data within a window.
 * Maintains running sums to avoid full window scans.
 */
public class FeatureAccumulator implements Serializable {

    private double sumPrice;
    private double sumPriceQuantity;
    private double sumQuantity;
    private double sumPriceSquared;
    private long count;
    private long latestIngestionTimestamp;

    public FeatureAccumulator() {
        this.sumPrice = 0.0;
        this.sumPriceQuantity = 0.0;
        this.sumQuantity = 0.0;
        this.sumPriceSquared = 0.0;
        this.count = 0;
        this.latestIngestionTimestamp = 0;
    }

    public void add(double price, double quantity) {
        this.sumPrice += price;
        this.sumPriceQuantity += price * quantity;
        this.sumQuantity += quantity;
        this.sumPriceSquared += price * price;
        this.count++;
    }

    public void add(double price, double quantity, long ingestionTimestamp) {
        add(price, quantity);
        if (ingestionTimestamp > this.latestIngestionTimestamp) {
            this.latestIngestionTimestamp = ingestionTimestamp;
        }
    }

    public FeatureAccumulator merge(FeatureAccumulator other) {
        this.sumPrice += other.sumPrice;
        this.sumPriceQuantity += other.sumPriceQuantity;
        this.sumQuantity += other.sumQuantity;
        this.sumPriceSquared += other.sumPriceSquared;
        this.count += other.count;
        if (other.latestIngestionTimestamp > this.latestIngestionTimestamp) {
            this.latestIngestionTimestamp = other.latestIngestionTimestamp;
        }
        return this;
    }

    public double getSma() {
        return count > 0 ? sumPrice / count : 0.0;
    }

    public double getVwap() {
        return sumQuantity > 0 ? sumPriceQuantity / sumQuantity : 0.0;
    }

    public double getVolatility() {
        if (count < 2) return 0.0;
        double mean = sumPrice / count;
        double variance = (sumPriceSquared / count) - (mean * mean);
        return Math.sqrt(Math.max(0.0, variance));
    }

    public long getCount() { return count; }
    public long getLatestIngestionTimestamp() { return latestIngestionTimestamp; }
}
