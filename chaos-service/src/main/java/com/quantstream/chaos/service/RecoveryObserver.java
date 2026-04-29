package com.quantstream.chaos.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.net.HttpURLConnection;
import java.net.URI;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class RecoveryObserver {

    private static final Logger log = LoggerFactory.getLogger(RecoveryObserver.class);

    private final Map<String, RecoveryReport> reports = new ConcurrentHashMap<>();

    public RecoveryReport measureRecovery(String service, String healthUrl, int timeoutSeconds) {
        log.info("Measuring recovery for {} (timeout={}s)...", service, timeoutSeconds);
        Instant start = Instant.now();
        boolean recovered = false;

        for (int i = 0; i < timeoutSeconds; i++) {
            try {
                Thread.sleep(1000);
                if (checkHealth(healthUrl)) {
                    recovered = true;
                    break;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        Duration duration = Duration.between(start, Instant.now());
        RecoveryReport report = new RecoveryReport(
                service, recovered, duration.toMillis(),
                System.currentTimeMillis()
        );

        reports.put(service, report);
        log.info("Recovery for {}: {} in {}ms", service, recovered ? "SUCCESS" : "TIMEOUT", duration.toMillis());
        return report;
    }

    public ConsistencyReport checkPostRecoveryConsistency(String clickhouseUrl) {
        log.info("Checking post-recovery data consistency...");
        try (Connection conn = DriverManager.getConnection(clickhouseUrl);
             Statement stmt = conn.createStatement()) {

            // Check for gaps in feature timestamps
            ResultSet rs = stmt.executeQuery("""
                SELECT symbol,
                       max(timestamp) as latest,
                       min(timestamp) as earliest,
                       count(*) as total_rows,
                       countDistinct(timestamp) as distinct_timestamps
                FROM quantstream.features
                WHERE timestamp > now() - INTERVAL 5 MINUTE
                GROUP BY symbol
                """);

            Map<String, SymbolConsistency> symbolData = new ConcurrentHashMap<>();
            while (rs.next()) {
                String symbol = rs.getString("symbol");
                long total = rs.getLong("total_rows");
                long distinct = rs.getLong("distinct_timestamps");
                boolean hasDuplicates = total > distinct;
                symbolData.put(symbol, new SymbolConsistency(symbol, total, distinct, hasDuplicates));
            }

            return new ConsistencyReport(symbolData, System.currentTimeMillis());

        } catch (Exception e) {
            log.error("Consistency check failed: {}", e.getMessage());
            return new ConsistencyReport(Map.of(), System.currentTimeMillis());
        }
    }

    private boolean checkHealth(String url) {
        try {
            HttpURLConnection conn = (HttpURLConnection) URI.create(url).toURL().openConnection();
            conn.setConnectTimeout(2000);
            conn.setReadTimeout(2000);
            int code = conn.getResponseCode();
            conn.disconnect();
            return code == 200;
        } catch (Exception e) {
            return false;
        }
    }

    public Map<String, RecoveryReport> getReports() {
        return reports;
    }

    public record RecoveryReport(String service, boolean recovered, long recoveryTimeMs, long timestamp) {}
    public record ConsistencyReport(Map<String, SymbolConsistency> symbols, long checkedAt) {}
    public record SymbolConsistency(String symbol, long totalRows, long distinctTimestamps, boolean hasDuplicates) {}
}
