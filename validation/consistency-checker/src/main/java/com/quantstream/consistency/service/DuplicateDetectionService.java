package com.quantstream.consistency.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class DuplicateDetectionService {

    private static final Logger log = LoggerFactory.getLogger(DuplicateDetectionService.class);

    @Value("${clickhouse.url}")
    private String clickhouseUrl;

    private final Counter duplicatesFound;
    private final Map<String, List<DuplicateRecord>> latestDuplicates = new ConcurrentHashMap<>();

    public DuplicateDetectionService(MeterRegistry registry) {
        this.duplicatesFound = Counter.builder("consistency.duplicates.found")
                .description("Number of duplicate records detected in ClickHouse")
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${consistency.check.interval:60000}")
    public void detectDuplicates() {
        log.info("Running duplicate detection check...");
        try (Connection conn = DriverManager.getConnection(clickhouseUrl);
             Statement stmt = conn.createStatement()) {

            String query = """
                SELECT symbol, timestamp, count(*) as cnt
                FROM quantstream.features
                WHERE timestamp > now() - INTERVAL 10 MINUTE
                GROUP BY symbol, timestamp
                HAVING cnt > 1
                ORDER BY cnt DESC
                LIMIT 100
                """;

            ResultSet rs = stmt.executeQuery(query);
            List<DuplicateRecord> duplicates = new ArrayList<>();

            while (rs.next()) {
                String symbol = rs.getString("symbol");
                long timestamp = rs.getTimestamp("timestamp").getTime();
                int count = rs.getInt("cnt");
                duplicates.add(new DuplicateRecord(symbol, timestamp, count));
                duplicatesFound.increment(count - 1);
            }

            latestDuplicates.put("latest", duplicates);

            if (!duplicates.isEmpty()) {
                log.warn("Found {} duplicate groups, total extra records: {}",
                        duplicates.size(),
                        duplicates.stream().mapToInt(d -> d.count() - 1).sum());
            } else {
                log.info("No duplicates found in last 10 minutes");
            }

        } catch (Exception e) {
            log.error("Duplicate detection failed: {}", e.getMessage());
        }
    }

    public List<DuplicateRecord> getLatestDuplicates() {
        return latestDuplicates.getOrDefault("latest", List.of());
    }

    public record DuplicateRecord(String symbol, long timestamp, int count) {}
}
