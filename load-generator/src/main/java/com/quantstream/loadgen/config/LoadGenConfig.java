package com.quantstream.loadgen.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
@ConfigurationProperties(prefix = "loadgen")
public class LoadGenConfig {

    private List<String> symbols = List.of("BTCUSDT", "ETHUSDT", "SOLUSDT");
    private int ratePerSecond = 1000;
    private boolean burstMode = false;
    private int burstMultiplier = 10;
    private int burstDurationSeconds = 5;
    private int burstIntervalSeconds = 30;
    private String kafkaTopic = "ticks";

    public List<String> getSymbols() { return symbols; }
    public void setSymbols(List<String> symbols) { this.symbols = symbols; }
    public int getRatePerSecond() { return ratePerSecond; }
    public void setRatePerSecond(int ratePerSecond) { this.ratePerSecond = ratePerSecond; }
    public boolean isBurstMode() { return burstMode; }
    public void setBurstMode(boolean burstMode) { this.burstMode = burstMode; }
    public int getBurstMultiplier() { return burstMultiplier; }
    public void setBurstMultiplier(int burstMultiplier) { this.burstMultiplier = burstMultiplier; }
    public int getBurstDurationSeconds() { return burstDurationSeconds; }
    public void setBurstDurationSeconds(int burstDurationSeconds) { this.burstDurationSeconds = burstDurationSeconds; }
    public int getBurstIntervalSeconds() { return burstIntervalSeconds; }
    public void setBurstIntervalSeconds(int burstIntervalSeconds) { this.burstIntervalSeconds = burstIntervalSeconds; }
    public String getKafkaTopic() { return kafkaTopic; }
    public void setKafkaTopic(String kafkaTopic) { this.kafkaTopic = kafkaTopic; }
}
