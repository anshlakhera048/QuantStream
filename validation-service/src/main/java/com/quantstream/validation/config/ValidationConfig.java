package com.quantstream.validation.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
@ConfigurationProperties(prefix = "validation")
public class ValidationConfig {

    private ClickHouseConfig clickhouse = new ClickHouseConfig();
    private List<String> symbols;
    private ScheduleConfig schedule = new ScheduleConfig();
    private ToleranceConfig tolerance = new ToleranceConfig();

    public ClickHouseConfig getClickhouse() { return clickhouse; }
    public void setClickhouse(ClickHouseConfig clickhouse) { this.clickhouse = clickhouse; }
    public List<String> getSymbols() { return symbols; }
    public void setSymbols(List<String> symbols) { this.symbols = symbols; }
    public ScheduleConfig getSchedule() { return schedule; }
    public void setSchedule(ScheduleConfig schedule) { this.schedule = schedule; }
    public ToleranceConfig getTolerance() { return tolerance; }
    public void setTolerance(ToleranceConfig tolerance) { this.tolerance = tolerance; }

    public static class ClickHouseConfig {
        private String jdbcUrl;
        public String getJdbcUrl() { return jdbcUrl; }
        public void setJdbcUrl(String jdbcUrl) { this.jdbcUrl = jdbcUrl; }
    }

    public static class ScheduleConfig {
        private int intervalSeconds;
        public int getIntervalSeconds() { return intervalSeconds; }
        public void setIntervalSeconds(int intervalSeconds) { this.intervalSeconds = intervalSeconds; }
    }

    public static class ToleranceConfig {
        private double absolute;
        private double relative;
        public double getAbsolute() { return absolute; }
        public void setAbsolute(double absolute) { this.absolute = absolute; }
        public double getRelative() { return relative; }
        public void setRelative(double relative) { this.relative = relative; }
    }
}
