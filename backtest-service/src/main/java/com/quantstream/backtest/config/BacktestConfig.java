package com.quantstream.backtest.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConfigurationProperties(prefix = "backtest")
public class BacktestConfig {

    private BinanceConfig binance = new BinanceConfig();
    private KafkaConfig kafka = new KafkaConfig();
    private ReplayConfig replay = new ReplayConfig();

    public BinanceConfig getBinance() { return binance; }
    public void setBinance(BinanceConfig binance) { this.binance = binance; }
    public KafkaConfig getKafka() { return kafka; }
    public void setKafka(KafkaConfig kafka) { this.kafka = kafka; }
    public ReplayConfig getReplay() { return replay; }
    public void setReplay(ReplayConfig replay) { this.replay = replay; }

    public static class BinanceConfig {
        private String restBaseUrl;
        public String getRestBaseUrl() { return restBaseUrl; }
        public void setRestBaseUrl(String restBaseUrl) { this.restBaseUrl = restBaseUrl; }
    }

    public static class KafkaConfig {
        private String topic;
        public String getTopic() { return topic; }
        public void setTopic(String topic) { this.topic = topic; }
    }

    public static class ReplayConfig {
        private double defaultSpeed;
        private double maxSpeed;
        public double getDefaultSpeed() { return defaultSpeed; }
        public void setDefaultSpeed(double defaultSpeed) { this.defaultSpeed = defaultSpeed; }
        public double getMaxSpeed() { return maxSpeed; }
        public void setMaxSpeed(double maxSpeed) { this.maxSpeed = maxSpeed; }
    }
}
