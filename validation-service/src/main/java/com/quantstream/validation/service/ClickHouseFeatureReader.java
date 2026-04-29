package com.quantstream.validation.service;

import com.quantstream.validation.config.ValidationConfig;
import com.quantstream.validation.model.FeatureSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.sql.*;
import java.util.Optional;

@Service
public class ClickHouseFeatureReader {

    private static final Logger log = LoggerFactory.getLogger(ClickHouseFeatureReader.class);
    private static final String QUERY =
            "SELECT symbol, timestamp, sma, vwap, volatility FROM quantstream.features " +
            "WHERE symbol = ? ORDER BY timestamp DESC LIMIT 1";

    private final ValidationConfig config;
    private Connection connection;

    public ClickHouseFeatureReader(ValidationConfig config) {
        this.config = config;
    }

    @PostConstruct
    public void init() {
        try {
            connection = DriverManager.getConnection(config.getClickhouse().getJdbcUrl());
            log.info("Connected to ClickHouse at {}", config.getClickhouse().getJdbcUrl());
        } catch (SQLException e) {
            log.error("Failed to connect to ClickHouse: {}", e.getMessage());
        }
    }

    public Optional<FeatureSnapshot> getLatest(String symbol) {
        if (connection == null) {
            reconnect();
            if (connection == null) return Optional.empty();
        }

        try (PreparedStatement stmt = connection.prepareStatement(QUERY)) {
            stmt.setString(1, symbol.toUpperCase());
            ResultSet rs = stmt.executeQuery();

            if (rs.next()) {
                FeatureSnapshot snapshot = new FeatureSnapshot(
                        rs.getString("symbol"),
                        rs.getTimestamp("timestamp").getTime(),
                        rs.getDouble("sma"),
                        rs.getDouble("vwap"),
                        rs.getDouble("volatility"),
                        "clickhouse"
                );
                return Optional.of(snapshot);
            }
        } catch (SQLException e) {
            log.error("Failed to query ClickHouse for {}: {}", symbol, e.getMessage());
            reconnect();
        }
        return Optional.empty();
    }

    private void reconnect() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
            connection = DriverManager.getConnection(config.getClickhouse().getJdbcUrl());
            log.info("Reconnected to ClickHouse");
        } catch (SQLException e) {
            log.error("Failed to reconnect to ClickHouse: {}", e.getMessage());
            connection = null;
        }
    }

    @PreDestroy
    public void close() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
        } catch (SQLException e) {
            log.error("Error closing ClickHouse connection: {}", e.getMessage());
        }
    }
}
