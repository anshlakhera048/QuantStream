package com.quantstream.backtest.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.quantstream.backtest.config.BacktestConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.util.ArrayList;
import java.util.List;

/**
 * Fetches historical trade data from Binance REST API.
 * Uses aggTrades endpoint which supports time range queries.
 */
@Service
public class BinanceHistoricalDataService {

    private static final Logger log = LoggerFactory.getLogger(BinanceHistoricalDataService.class);
    private static final int MAX_RESULTS_PER_REQUEST = 1000;

    private final BacktestConfig config;
    private final RestTemplate restTemplate;
    private final ObjectMapper objectMapper;

    public BinanceHistoricalDataService(BacktestConfig config) {
        this.config = config;
        this.restTemplate = new RestTemplate();
        this.objectMapper = new ObjectMapper();
    }

    /**
     * Fetches aggregate trades for a symbol between start and end time.
     * Paginates automatically using fromId.
     */
    public List<TradeRecord> fetchTrades(String symbol, long startTime, long endTime) {
        List<TradeRecord> allTrades = new ArrayList<>();
        long currentStart = startTime;

        while (currentStart < endTime) {
            String url = String.format(
                    "%s/api/v3/aggTrades?symbol=%s&startTime=%d&endTime=%d&limit=%d",
                    config.getBinance().getRestBaseUrl(),
                    symbol.toUpperCase(),
                    currentStart,
                    endTime,
                    MAX_RESULTS_PER_REQUEST
            );

            try {
                String response = restTemplate.getForObject(url, String.class);
                JsonNode trades = objectMapper.readTree(response);

                if (!trades.isArray() || trades.isEmpty()) {
                    break;
                }

                long lastTimestamp = currentStart;
                for (JsonNode trade : trades) {
                    TradeRecord record = new TradeRecord(
                            symbol.toUpperCase(),
                            trade.get("p").asDouble(),
                            trade.get("q").asDouble(),
                            trade.get("T").asLong()
                    );
                    allTrades.add(record);
                    lastTimestamp = record.eventTime();
                }

                // Move window forward to avoid duplicates
                currentStart = lastTimestamp + 1;

                if (trades.size() < MAX_RESULTS_PER_REQUEST) {
                    break; // No more data
                }

                log.debug("Fetched {} trades, total so far: {}", trades.size(), allTrades.size());

            } catch (Exception e) {
                log.error("Error fetching trades from Binance for {}: {}", symbol, e.getMessage());
                break;
            }
        }

        log.info("Fetched {} total trades for {} [{} - {}]", allTrades.size(), symbol, startTime, endTime);
        return allTrades;
    }

    public record TradeRecord(String symbol, double price, double quantity, long eventTime) {}
}
