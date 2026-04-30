# QuantStream — Deep Dive (Internal Documentation)

---

## 1. Purpose

QuantStream is a real-time financial feature engineering pipeline that demonstrates production-grade stream processing at scale. It ingests live cryptocurrency trade data from Binance, computes rolling financial indicators (SMA, VWAP, Volatility) using Apache Flink's sliding window semantics, and serves computed features with sub-second latency through a dual-write architecture (Redis for online, ClickHouse for offline).

**Why it exists:**
- Demonstrates event-driven architecture with exactly-once processing guarantees
- Showcases dual-store consistency patterns (hot/cold) common in ML feature stores
- Provides a testbed for chaos engineering, load testing, and observability in streaming systems
- Serves as a reference implementation for financial data pipelines with schema evolution

---

## 2. System Design

### High-Level Architecture

```
Binance WS → Ingestion → Kafka (ticks) → Flink → Redis (online) + ClickHouse (offline)
                                                         ↓
                                                   Feature API → Trading Signals
```

### Design Principles

| Principle | Implementation |
|-----------|---------------|
| Event sourcing | Kafka as immutable log; replay via consumer offset reset |
| Exactly-once within Flink | Checkpointing (5s) + RocksDB state backend |
| Idempotent sinks | Redis SETEX overwrites; ClickHouse INSERT ignores dupes via MergeTree |
| Schema evolution | Avro + Schema Registry with BACKWARD compatibility |
| Backpressure handling | Flink's credit-based flow control + watermark lag metrics |
| Separation of concerns | Each service has a single responsibility and communicates via Kafka |

### Service Boundaries

- **Ingestion Service (8082)**: WebSocket → Avro serialization → Kafka producer
- **Flink Job**: Stateful stream processing (keyed windows, event-time semantics)
- **Feature Service (8080)**: REST reads from Redis, generates trading signals
- **Backtest Service (8084)**: Deterministic replay into Kafka from ClickHouse
- **Validation Service (8085)**: Cross-store consistency checks (Redis vs ClickHouse)
- **Quality Service (8089)**: Feature sanity checks + drift detection
- **Consistency Checker (8087)**: Data loss detection (Kafka offset vs ClickHouse count)
- **Chaos Service (8088)**: Controlled failure injection via Docker API
- **Load Generator (8086)**: Synthetic tick generation for stress testing

---

## 3. Tech Stack Justification

| Technology | Version | Why |
|------------|---------|-----|
| **Java 17** | 17 | LTS release; records, sealed classes, text blocks for cleaner domain models |
| **Spring Boot** | 3.2.5 | Production-ready microservice framework; actuator for health/metrics; auto-config for Redis/Kafka |
| **Apache Flink** | 1.18.1 | Best-in-class for stateful stream processing; event-time semantics; RocksDB for large state; exactly-once checkpointing |
| **Apache Kafka** | Confluent 7.6.0 | Durable, partitioned, replayable message bus; Schema Registry for contract enforcement |
| **Redis 7** | 7.x (Lettuce) | Sub-millisecond reads for online serving; async pipelining for high-throughput writes |
| **ClickHouse** | 24.1 | Columnar OLAP for analytical queries over feature history; 100x compression; fast aggregations |
| **Avro** | 1.11.3 | Compact binary serialization; schema evolution support; Schema Registry integration |
| **Resilience4j** | 2.2.0 | Circuit breaker + retry for Redis reads; prevents cascade failures |
| **Docker Compose** | 3.8 | Local development and integration testing; 16-container topology |
| **Micrometer + Prometheus** | — | Metrics pipeline; custom gauges/counters exposed via `/actuator/prometheus` |

### Why NOT alternatives?

- **Kafka Streams vs Flink**: Flink offers true event-time processing, larger state handling via RocksDB, and richer windowing semantics. Kafka Streams is simpler but limited for complex stateful computations.
- **Spark Structured Streaming vs Flink**: Flink has lower latency (true record-at-a-time), while Spark operates in micro-batches. For sub-second feature freshness, Flink wins.
- **MongoDB vs ClickHouse**: ClickHouse provides 10-100x better query performance for time-series analytics (columnar storage, vectorized execution).
- **Jedis vs Lettuce**: Lettuce is non-blocking, supports async pipelining, and is the default Spring Data Redis driver.

---

## 4. Core Modules Breakdown

### 4.1 Ingestion Service (`ingestion-service/`)

**Responsibility**: Connect to Binance WebSocket, parse trade events, serialize to Avro, produce to Kafka.

**Key Classes**:
- `BinanceWebSocketClient` — Manages WebSocket lifecycle, reconnection with exponential backoff
- `TickEventProducer` — Kafka producer with Schema Registry serializer
- `AvroSchemaConfig` — Configures Avro serialization with schema registry URL

**Error Handling**: Malformed messages → DLQ topic; connection failures → exponential backoff (max 30s)

### 4.2 Flink Job (`flink-job/`)

**Responsibility**: Stateful stream processing — consumes ticks, applies sliding windows, computes features, writes to Redis + ClickHouse.

**Key Classes**:
- `FeaturePipelineJob` — Main entry point; defines the DataStream topology
- `FeatureComputeFunction` — ProcessWindowFunction computing SMA/VWAP/Volatility
- `RedisSink` — Async Lettuce pipelining; micro-batch of 50, flush every 1s, 3 retries with exponential backoff
- `ClickHouseSink` — Batch JDBC inserts; batch size 100, flush every 5s, reconnection logic
- `CheckpointMonitorFunction` — Exposes checkpoint duration/success/failure metrics
- `BackpressureMonitorFunction` — Tracks watermark lag and processing delay
- `MetricsMapFunction` — Throughput and latency metrics

**Window Configuration**: Sliding window — 60s size, 5s slide. Event-time with 2s bounded out-of-orderness watermarks.

**State Backend**: RocksDB (incremental checkpoints, 5000ms interval, EXACTLY_ONCE)

### 4.3 Feature Service (`feature-service/`)

**Responsibility**: REST API serving computed features from Redis; generates trading signals via pluggable strategies.

**Key Classes**:
- `FeatureController` — REST endpoints: `/features/{symbol}`, `/signals/{symbol}`
- `RedisFeatureRepository` — Reads JSON from Redis key `feature:{SYMBOL}`
- `StrategyRegistry` — Auto-discovers strategy beans; supports MEAN_REVERSION, MOMENTUM
- `MeanReversionStrategy` / `MomentumStrategy` — Signal generation logic

**Resilience**: Resilience4j circuit breaker on Redis reads; 3 retries with 100ms backoff; in-memory cache fallback.

### 4.4 Backtest Service (`backtest-service/`)

**Responsibility**: Deterministic replay of historical data from ClickHouse back into Kafka for backtesting.

**Key Classes**:
- `ReplayService` — Reads features from ClickHouse by time range, replays into Kafka at controlled rate
- `BacktestController` — REST API to start/stop/status replay jobs

### 4.5 Validation Service (`validation-service/`)

**Responsibility**: Cross-store consistency validation (Redis vs ClickHouse).

**Key Classes**:
- `RedisFeatureReader` — Reads latest feature from Redis (opsForValue + JSON parse)
- `ClickHouseFeatureReader` — Reads latest feature from ClickHouse via JDBC
- `ConsistencyValidator` — Compares values within configurable tolerance (absolute: 0.001, relative: 1%)

### 4.6 Quality Service (`quality-service/`)

**Responsibility**: Continuous data quality monitoring — sanity checks + drift detection.

**Key Classes**:
- `FeatureSanityService` — Checks for NaN/Infinity, out-of-range SMA/VWAP, SMA-VWAP divergence
- `DriftDetectionService` — Rolling SMA baseline comparison; alerts when deviation exceeds 5%

### 4.7 Consistency Checker (`validation/consistency-checker/`)

**Responsibility**: Detects data loss by comparing Kafka consumer offsets against ClickHouse row counts.

### 4.8 Chaos Service (`chaos-service/`)

**Responsibility**: Failure injection via Docker API — stop/start containers, inject network delays.

### 4.9 Load Generator (`load-generator/`)

**Responsibility**: Synthetic tick generation at configurable rates (default 1000/s) with burst mode support.

---

## 5. Critical Workflows

### 5.1 Happy Path: Tick → Feature → Signal

```
1. Binance sends trade: {"symbol":"BTCUSDT","price":65000.50,"qty":0.5,"time":1700000000000}
2. Ingestion service validates, wraps in Avro envelope with schema_version, ingestion_timestamp
3. Published to Kafka topic "ticks", partition = hash(symbol) % 6
4. Flink consumes with event-time watermark (trade time - 2s allowed lateness)
5. Event enters sliding window [T-60s, T] for key "BTCUSDT"
6. Window fires every 5s slide; FeatureComputeFunction calculates:
   - SMA = avg(prices in window)
   - VWAP = sum(price * qty) / sum(qty)
   - Volatility = stddev(prices)
7. Result written to Redis: SETEX "feature:BTCUSDT" 300 '{"sma":65100,"vwap":65050,"volatility":120,...}'
8. Same result batch-inserted into ClickHouse
9. Feature API reads Redis: GET "feature:BTCUSDT" → JSON → FeatureSnapshot
10. Strategy engine evaluates: if price < SMA - 2*volatility → BUY signal
```

### 5.2 Schema Evolution

```
1. Developer adds field to schemas/tick-event.avsc (with default value)
2. Schema Registry validates BACKWARD compatibility
3. New producers write with new schema; old consumers still read (ignore new fields)
4. Flink job picks up new fields after restart (reads schema from registry)
```

### 5.3 Failure Recovery

```
1. Flink job crashes mid-checkpoint
2. JobManager detects TaskManager failure
3. Job restarts from last successful checkpoint (RocksDB state restored)
4. Kafka consumer offsets reset to checkpoint position
5. Events re-processed from checkpoint offset → exactly-once within Flink
6. Redis/ClickHouse sinks: idempotent writes (SETEX overwrites, ClickHouse deduplicates)
```

### 5.4 Backpressure Handling

```
1. Sink throughput drops (e.g., Redis slow)
2. Flink output buffers fill → credit-based backpressure propagates upstream
3. Kafka consumer slows down (stops polling)
4. watermark_lag_ms metric increases → alert triggers
5. Auto-scaling or manual intervention to increase parallelism
```

---

## 6. Performance Considerations

| Metric | Target | Implementation |
|--------|--------|----------------|
| End-to-end latency | < 500ms | Event-time windows + async Redis writes |
| Throughput | 10,000+ events/s | Kafka 6 partitions, Flink parallelism, Redis pipelining |
| Feature freshness | < 5s | 5s window slide interval |
| Redis write latency | < 10ms (p99) | Lettuce async pipelining, micro-batch 50 |
| ClickHouse insert rate | ~20 inserts/s | Batch 100 records or 5s flush |
| Checkpoint duration | < 2s | Incremental RocksDB checkpoints |

**Optimizations Applied**:
- Redis pipelining: 50 commands batched → 1 round-trip instead of 50
- ClickHouse batch inserts: amortize network overhead across 100 rows
- Flink watermarks with 2s tolerance: balance latency vs completeness
- Kafka partitioning by symbol: ensures per-symbol ordering without global coordination

---

## 7. Scalability Design

### Horizontal Scaling Points

| Component | Scale Strategy |
|-----------|---------------|
| Kafka | Add partitions (currently 6); add brokers for throughput |
| Flink | Increase parallelism (matches partition count); add TaskManagers |
| Redis | Redis Cluster (shard by key prefix); read replicas for API |
| ClickHouse | ReplicatedMergeTree + sharding by symbol hash |
| Ingestion | Multiple instances with different symbol assignments |
| Feature API | Stateless; horizontal pod autoscaling behind load balancer |

### Bottleneck Analysis

1. **Kafka partitions** — 6 partitions caps Flink consumer parallelism at 6
2. **Single Redis instance** — All writes go to one node; Redis Cluster needed beyond 100K ops/s
3. **Flink checkpoint size** — Grows with window state; managed via incremental checkpoints
4. **ClickHouse single node** — Acceptable for current scale; shard for >1M inserts/s

### Scaling Path: 1K → 100K events/s

```
1K:   Current setup (1 Kafka broker, 6 partitions, 1 Flink TM)
10K:  Add Flink TaskManagers (parallelism=6), tune batch sizes
50K:  Add Kafka brokers, increase partitions to 24, Redis Cluster (3 shards)
100K: ClickHouse cluster (3 shards), Flink checkpoints to S3, dedicated ZooKeeper
```

---

## 8. Failure Handling

### Per-Component Failure Modes

| Component | Failure | Recovery |
|-----------|---------|----------|
| Ingestion WS disconnect | Exponential backoff reconnect (max 30s) | Auto-reconnect; missed ticks lost |
| Kafka broker down | Producer retries (3x); ISR handles replication | Automatic leader election |
| Flink TaskManager crash | Checkpoint restore; re-consume from offset | Exactly-once restored from last checkpoint |
| Redis unavailable | Circuit breaker opens (Resilience4j) | Fallback to in-memory cache; reconnect on half-open |
| ClickHouse down | Batch retries (3x exponential backoff) | Reconnection logic in sink; buffered writes |
| Schema Registry down | Cached schemas in producer/consumer | Graceful degradation; new schemas can't register |

### Chaos Testing Scenarios

The chaos service (`/chaos/*` endpoints) supports:
- Kill/restart individual containers
- Simulate network partitions (iptables rules)
- Inject latency on Redis/ClickHouse connections
- Kafka broker shutdown (test ISR failover)

### Dead Letter Queue

Malformed messages that fail Avro deserialization → `dlq` topic (3 partitions). No consumer currently processes DLQ (manual inspection only).

---

## 9. Testing Strategy

| Layer | Type | Tools | Coverage |
|-------|------|-------|----------|
| Unit | Feature computation logic | JUnit 5, Mockito | SMA/VWAP/Volatility math |
| Integration | Flink job with embedded Kafka | Flink MiniCluster, EmbeddedKafka | End-to-end data flow |
| Contract | Schema compatibility | Schema Registry compatibility checks | Avro evolution |
| Load | Throughput and latency | Load Generator service (synthetic ticks) | Up to 50K events/s |
| Chaos | Resilience | Chaos Service (Docker API) | Container kill/restart recovery |
| Consistency | Data correctness | Validation Service + Consistency Checker | Redis vs ClickHouse agreement |
| Quality | Feature drift | Quality Service | Sanity bounds + SMA drift |

### Running Tests

```bash
# Unit tests (per service)
cd feature-service && mvn test

# Full system integration (requires Docker)
docker compose up -d
./scripts/start.sh
# Wait for health checks, then:
curl http://localhost:8085/validate
curl http://localhost:8089/quality/anomalies
```

---

## 10. Deployment Model

### Local Development

```bash
docker compose up -d        # 16 containers
./scripts/create-topics.sh  # Kafka topics (run inside kafka container)
# Services auto-start via Docker Compose depends_on with health checks
```

### Container Topology (docker-compose.yml)

| Container | Image | Resources | Health Check |
|-----------|-------|-----------|--------------|
| zookeeper | confluentinc/cp-zookeeper:7.6.0 | — | TCP 2181 |
| kafka | confluentinc/cp-kafka:7.6.0 | — | kafka-broker-api-versions |
| schema-registry | confluentinc/cp-schema-registry:7.6.0 | — | HTTP /subjects |
| redis | redis:7-alpine | — | redis-cli ping |
| clickhouse | clickhouse/clickhouse-server:24.1 | — | clickhouse-client query |
| init-clickhouse | clickhouse-server:24.1 | — | Runs once (init SQL) |
| ingestion-service | Custom (Java 17 slim) | — | /actuator/health |
| flink-job | Custom (Flink 1.18.1) | — | process check |
| feature-service | Custom (Java 17 slim) | — | /actuator/health |
| backtest-service | Custom | — | /actuator/health |
| validation-service | Custom | — | /actuator/health |
| quality-service | Custom | — | /actuator/health |
| consistency-checker | Custom | — | /actuator/health |
| chaos-service | Custom | — | /actuator/health |
| load-generator | Custom | — | /actuator/health |

### Kubernetes (k8s/)

The `k8s/` directory contains manifests for production deployment (Deployments, Services, ConfigMaps, HPA). Not fully validated yet.

---

## 11. Interview-Focused Q&A

### Architecture Questions

**Q: Why dual-write to Redis and ClickHouse instead of CDC from one store?**
A: Different access patterns. Redis serves point lookups with <1ms latency for online serving. ClickHouse serves analytical queries over historical windows. CDC adds latency and operational complexity. The Flink job already has the data in memory during window computation — writing to both is simpler and has lower end-to-end latency. Idempotent writes handle duplicates.

**Q: How do you ensure exactly-once processing?**
A: Within Flink: checkpoint-based (aligned barriers, RocksDB incremental snapshots, 5s interval). On failure, state restores from checkpoint and Kafka offsets reset. Externally: Redis SETEX is idempotent (latest value wins). ClickHouse MergeTree deduplicates on ORDER BY key during merge. So we get exactly-once semantics end-to-end in practice.

**Q: What happens if the Flink job is down for 10 minutes?**
A: Kafka retains data (24h retention). When Flink restarts, it resumes from the last checkpoint offset. Backlog is processed at full throughput (no rate limiting). Windows may emit late results for the recovery period. Redis features update once windows complete. ClickHouse gets the backfill. watermark_lag metric spikes until caught up.

### Data Engineering Questions

**Q: Why sliding windows instead of tumbling?**
A: Sliding windows (60s/5s) provide smoother feature updates — every 5 seconds, the API gets a new SMA/VWAP reflecting the last 60s. Tumbling windows (60s) would only update once per minute, creating stale features between updates.

**Q: How do you handle late data?**
A: 2s allowed lateness in watermark strategy. Events arriving within 2s of watermark are included in the correct window. Beyond that, they're dropped (acceptable for real-time features — sub-second accuracy isn't critical for 60s rolling averages).

**Q: How would you add a new feature (e.g., RSI)?**
A: Add computation to `FeatureComputeFunction` (access to full window of ticks). Add field to Avro schema (backward-compatible — add with default). Redis JSON and ClickHouse table both accommodate new fields without migration. Feature API reads new field from JSON. Zero downtime.

### Operations Questions

**Q: How do you detect data quality issues?**
A: Three layers: (1) FeatureSanityService checks bounds (NaN, negative volatility, SMA range), (2) DriftDetectionService compares current SMA to rolling baseline (>5% deviation alerts), (3) ConsistencyChecker compares Kafka offsets to ClickHouse row counts for data loss detection.

**Q: How would you debug a silent data loss?**
A: Check consistency-checker endpoint → shows Kafka offset vs ClickHouse count. If diverged: check DLQ topic for deserialization failures, check Flink checkpoint metrics for failures, check ClickHouse sink retry logs. The watermark_lag metric indicates if Flink is falling behind.

**Q: What's your observability story?**
A: Every service exposes `/actuator/prometheus`. Custom metrics: events_processed_total, checkpoint_duration_ms, watermark_lag_ms, quality.anomalies.detected, quality.drift.detected. Dashboards in `dashboards/` directory (Grafana JSON). Alerts on watermark lag >10s, checkpoint failures, drift detection.

### Scale Questions

**Q: What's the throughput ceiling of this design?**
A: Current single-node: ~10-20K events/s (bottleneck: Kafka partition count = Flink parallelism). With 24 partitions + 4 TaskManagers: ~50K. Beyond that: Redis Cluster, ClickHouse sharding, multiple Kafka brokers. The design is linearly scalable at each layer.

**Q: How would you serve 10,000 concurrent API requests?**
A: Feature API is stateless — horizontal scaling behind load balancer. Redis handles 100K+ ops/s. Add read replicas if needed. Cache-aside pattern with local in-memory cache (already implemented as Resilience4j fallback). CDN for non-real-time endpoints.

---

## 12. Possible Extensions

| Extension | Complexity | Value |
|-----------|-----------|-------|
| **ML model serving** | Medium | Deploy ONNX/PMML models that consume features in real-time for predictions |
| **Multi-exchange support** | Low | Add Coinbase/Kraken WebSocket adapters to ingestion service |
| **Feature versioning** | Medium | Track schema_version in features; serve specific versions via API |
| **Alerting pipeline** | Low | Kafka consumer on drift/anomaly events → PagerDuty/Slack webhook |
| **A/B testing for strategies** | Medium | Split traffic by percentage; compare signal performance |
| **Time-travel queries** | Medium | ClickHouse temporal queries: "what was SMA at T-1h?" |
| **Auto-scaling** | Medium | KEDA-based scaling on Kafka consumer lag |
| **Data lineage** | High | OpenLineage integration in Flink job for end-to-end data provenance |
| **Multi-tenancy** | High | Namespace features per user/team; RBAC on API |
| **Real-time dashboards** | Low | WebSocket push from Feature API; Grafana live panels |
| **Orderbook features** | Medium | Ingest L2 orderbook; compute bid-ask spread, depth imbalance |
| **Backtesting framework** | High | Full event-time simulation with PnL calculation and Sharpe ratio |
