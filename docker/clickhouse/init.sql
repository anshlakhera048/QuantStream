CREATE DATABASE IF NOT EXISTS quantstream;

CREATE TABLE IF NOT EXISTS quantstream.features
(
    symbol      String,
    timestamp   DateTime64(3),
    sma         Float64,
    vwap        Float64,
    volatility  Float64
)
ENGINE = MergeTree()
PARTITION BY toDate(timestamp)
ORDER BY (symbol, timestamp)
TTL toDateTime(timestamp) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;
