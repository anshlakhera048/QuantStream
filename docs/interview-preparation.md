# AlphaStream — Interview Preparation Guide

---

## 1. System Design Explanation

### 1.1 — 30-Second Pitch

> I built a real-time feature engineering pipeline that ingests live market trades from Binance via WebSocket, processes them through Kafka and Flink using event-time semantics and sliding windows, computes financial features—SMA, VWAP, volatility—and serves trading signals with sub-second latency through a REST API backed by Redis. The system handles schema evolution with Avro + Schema Registry, supports deterministic replay for backtesting, validates online-vs-offline feature consistency, and includes chaos testing to verify recovery guarantees. It's designed around exactly-once processing within Flink and at-least-once delivery to external sinks with idempotent writes.

---

### 1.2 — 5-Minute Explanation

**Architecture walkthrough:**

Six core stages connected by Kafka as the central nervous system:

1. **Ingestion Service** (Spring Boot) — Connects to Binance WebSocket trade streams. Parses JSON, validates, serializes to Avro (Schema Registry), publishes to `ticks` topic (6 partitions, keyed by symbol). Malformed messages go to a `dlq` topic.

2. **Kafka** (Confluent 7.6) — Durable, partitioned message bus. Topics: `ticks` (raw events), `features` (computed), `dlq`. Provides replay capability and decouples producers from consumers.

3. **Flink Job** (DataStream API, RocksDB state) — Consumes `ticks` with event-time watermarks (2s bounded out-of-orderness). Keys by symbol, applies sliding windows (60s window, 5s slide), computes SMA/VWAP/Volatility incrementally via an accumulator pattern. Checkpoints every 5s with EXACTLY_ONCE mode.

4. **Redis** (online store) — Receives computed features via async Lettuce pipelining (batches of 50, 1s flush interval). Serves real-time reads for the API layer. TTL of 300s ensures stale data expires.

5. **ClickHouse** (offline store) — Receives the same features via batch JDBC inserts (100 records or 5s flush). MergeTree engine partitioned by date. Used for historical analytics and consistency validation.

6. **Feature Service** (Spring Boot) — REST API reading from Redis. Pluggable strategy engine (Mean Reversion, Momentum). Circuit breaker + retry on Redis reads with in-memory fallback cache.

**Key decisions:**
- Event-time over processing-time: correctness under replay, late events, clock skew
- Sliding windows: 12 overlapping computations per minute gives smooth, responsive signals
- Dual-write to Redis + ClickHouse: serving latency vs analytical depth
- Avro + Schema Registry: type safety, evolution, backward compatibility enforcement

---

### 1.3 — 20-Minute Deep Dive

**Data Contracts:**
- Avro schema with `schema_version` field, BACKWARD compatibility enforced
- Tick: `{symbol, price, quantity, event_time, ingestion_timestamp}`
- Feature: `{schema_version, symbol, timestamp, sma_1m, vwap_1m, volatility_1m}`
- `ingestion_timestamp` propagated end-to-end for latency measurement

**Processing Guarantees:**
- Kafka → Flink: Exactly-once via Flink checkpointing (Kafka offsets committed atomically with state)
- Flink → Redis: At-least-once. Safe because Redis SET is idempotent (last writer wins, keyed by symbol)
- Flink → ClickHouse: At-least-once. Duplicates possible; detected by consistency-checker service
- End-to-end: Effectively-once for the online path (idempotent overwrites)

**State Management:**
- RocksDB state backend: spills to disk, handles state larger than memory
- Checkpoint interval: 5s, timeout: 60s, max concurrent: 1
- RETAIN_ON_CANCELLATION: allows manual recovery from specific checkpoint
- Incremental accumulator: O(1) per event (running sums, not storing individual events)

**Resilience:**
- Redis sink: 3 retries, exponential backoff (200ms → 400ms → 800ms), reconnect on failure
- ClickHouse sink: 3 retries, exponential backoff (500ms base), connection state check
- Feature Service: Resilience4j retry (3 attempts, 200ms) + circuit breaker (10-call window, 50% threshold, 10s half-open wait)
- Fallback: ConcurrentHashMap cache serves stale data when circuit is open

**Operational tooling:**
- Consistency-checker: detects duplicates and data loss (Kafka offsets vs ClickHouse rows)
- Chaos service: Docker-based fault injection (stop Kafka/Redis, restart Flink)
- Quality service: feature sanity checks + drift detection (rolling mean deviation)
- Load generator: configurable rate (default 1000/s) with burst mode (10x multiplier)
- Deterministic replay: controllable clock (REALTIME / ACCELERATED / MAX_THROUGHPUT) with pause/resume

---

## 2. Trade-Off Analysis

### Flink vs Spark Structured Streaming

| Aspect | Flink (chosen) | Spark Streaming |
|--------|---------------|-----------------|
| Latency | True per-event, ms-level | Micro-batch, 100ms-1s minimum |
| State | Native, incremental checkpoints | State store backed by HDFS |
| Event-time | First-class watermarks | Supported but less mature |
| Exactly-once | Built into checkpointing | Requires WAL or idempotent sinks |
| Operability | Complex but mature JobManager/TaskManager | Easier with existing Spark cluster |

**Why Flink:** The pipeline needs per-event latency for trading signals, first-class event-time support for correct window semantics under replay, and native RocksDB state backend for efficient incremental aggregation. Spark's micro-batch model would add 100ms-1s to every feature computation.

**When I'd choose Spark:** If the organization already had a Spark cluster, if latency requirements were >1s, or if the workload was more batch-oriented (daily feature recomputation).

---

### Redis vs Cassandra / DynamoDB

| Aspect | Redis (chosen) | Cassandra | DynamoDB |
|--------|---------------|-----------|----------|
| Read latency | <1ms | 2-5ms | 5-10ms |
| Write model | SET (overwrite) | Append | PUT |
| TTL | Native per-key | Native per-column | Native per-item |
| Consistency | Strong (single node) | Eventual | Eventual/Strong |
| Scalability | Limited (single writer) | Linear | Auto-scale |
| Cost | Memory-bound | Disk-efficient | Pay-per-request |

**Why Redis:** Feature serving requires <1ms reads. The data model is simple (one JSON blob per symbol, overwritten every 5s). The write volume is low (3 symbols × 12 windows/min = 36 writes/min). Redis SET is naturally idempotent, which gives us effectively-once semantics for free.

**When I'd choose Cassandra:** If we had 10,000+ symbols or needed multi-region replication. Cassandra's write amplification is acceptable when read latency of 2-5ms is tolerable.

**When I'd choose DynamoDB:** Serverless deployment, auto-scaling with minimal ops, or if the feature store needed to serve ML training at scale with GSIs.

---

### ClickHouse vs S3/Parquet

| Aspect | ClickHouse (chosen) | S3 + Parquet |
|--------|---------------------|-------------|
| Query latency | 100ms for scans | Seconds (with Athena/Presto) |
| Write model | Batch INSERT | File upload |
| Real-time? | Yes (MergeTree) | No (eventual consistency) |
| Aggregation | Columnar vectorized | Push-down varies |
| Cost | Compute-bound | Storage-cheap |
| Schema | CREATE TABLE | Schema-on-read |

**Why ClickHouse:** We need near-real-time queries for the consistency-checker (compare Redis vs offline store within 10 minutes). MergeTree partitioned by date with `ORDER BY (symbol, timestamp)` gives us fast time-range scans. The validation service queries latest features every 30 seconds—S3 can't serve that.

**When I'd choose S3/Parquet:** Long-term archival (>30 days), cost optimization for historical ML training datasets, or if query patterns are batch-only (nightly model training).

---

### Event-Time vs Processing-Time

**Chosen: Event-time with 2s bounded out-of-orderness.**

Why:
- **Correctness under replay:** When replaying historical data at 10x speed, processing-time would assign wrong timestamps. Event-time ensures identical results.
- **Late event handling:** Network jitter from Binance can delay events by 1-2s. Event-time windows handle this gracefully.
- **Determinism:** Same input → same output regardless of when processed.

Cost:
- 2s additional latency (watermark delay before window fires)
- Window state kept until watermark passes window-end + allowed-lateness
- Idle partitions need idleness detection (set to 30s) to avoid watermark stall

---

### Sliding vs Tumbling Windows

**Chosen: Sliding (60s window, 5s slide) = 12 overlapping windows.**

Why:
- **Smoother signals:** Features update every 5s rather than jumping every 60s. Mean-reversion strategy needs gradual changes to avoid false signals.
- **Responsiveness:** A sudden price spike is reflected in the next 5s emission, not after waiting up to 60s.

Cost:
- 12× more state than tumbling windows (each event belongs to 12 windows)
- 12× more output events
- Higher checkpoint size

When tumbling is better: High-cardinality keys where state is already large, or when consumers only need periodic snapshots (e.g., dashboard refresh every 60s).

---

## 3. Failure Scenarios

### Kafka Outage

| Aspect | Behavior |
|--------|----------|
| **What breaks** | Ingestion service can't publish; Flink source stops receiving; backpressure builds |
| **Automatic recovery** | Flink pauses consumption, resumes from committed offsets when Kafka returns. Ingestion service uses `on-failure` restart and reconnects. |
| **Data loss** | None if outage < Kafka retention (168h default). Events buffered in ingestion service's internal queue may be lost if JVM crashes during outage. |
| **Intervention needed** | If outage exceeds retention, manual reset of consumer offsets. If ingestion OOMs from buffering, restart. |
| **Measured impact** | Chaos service measures: typically 5-15s recovery after Kafka returns |

### Flink Crash

| Aspect | Behavior |
|--------|----------|
| **What breaks** | Feature computation stops. Redis features go stale (TTL 300s). ClickHouse stops receiving. |
| **Automatic recovery** | Docker restart policy: `on-failure`. Job restores from latest checkpoint (RocksDB state + Kafka offsets). Resumes from last committed position. |
| **Data loss** | At most 5s of events (one checkpoint interval) need reprocessing. Redis overwrites make reprocessing idempotent. ClickHouse may get duplicates. |
| **Intervention needed** | If checkpoint is corrupted, manual rollback to earlier checkpoint via `RETAIN_ON_CANCELLATION`. |
| **Latency impact** | Gap of ~30-60s (restart + checkpoint restore + state rebuild) |

### Redis Failure

| Aspect | Behavior |
|--------|----------|
| **What breaks** | Feature API can't serve fresh data. Flink Redis sink starts failing. |
| **Automatic recovery** | **Flink side:** Retry 3× with backoff, then reconnect. Buffer clears on persistent failure (data lost from buffer). **API side:** Circuit breaker opens after 5/10 failures. Falls back to in-memory cache (stale data). |
| **Data loss** | No Kafka data loss. Redis buffer (up to 50 records) may be dropped. Features recomputed on next window emission. |
| **Intervention needed** | If Redis stays down >5min, features expire (TTL 300s) and API returns empty until Redis + Flink catch up. |
| **User impact** | Clients get stale data (fallback) or 503 if cache is empty |

### ClickHouse Slowdown

| Aspect | Behavior |
|--------|----------|
| **What breaks** | ClickHouse sink buffer grows. If flush retries exhaust, buffer cleared (offline data gap). |
| **Automatic recovery** | Retry 3× with 500ms exponential backoff. Connection state checked before retry. Buffer cleared on failure to prevent OOM. |
| **Data loss** | Up to 100 records (batch size) lost per failed flush. Does NOT affect Redis or API serving. |
| **Intervention needed** | ClickHouse may need compaction, memory tuning, or MergeTree parts merge. Gaps detectable via consistency-checker. |
| **Pipeline impact** | None—Redis path is independent. Only offline analytics affected. |

### Schema Evolution Mistake

| Aspect | Behavior |
|--------|----------|
| **What breaks** | If breaking change bypasses Registry: Flink deserialization fails, events go to DLQ or pipeline crashes. |
| **Protection** | BACKWARD compatibility enforcement rejects breaking changes at registration time. schema-evolution-test.sh validates before deploy. |
| **Automatic recovery** | If Flink crashes, it restores from checkpoint with old schema. New schema must be rolled back in Registry. |
| **Intervention needed** | Rollback schema version in Registry. Restart Flink with corrected deserializer. May need to reset consumer offsets past bad records. |

---

## 4. Scaling Discussion

### Scaling to 10× Throughput (1000 → 10,000 events/s)

| Layer | Current | 10× Strategy |
|-------|---------|-------------|
| Kafka | 6 partitions | 24-30 partitions. Key by symbol ensures ordering. |
| Flink | 1 TM, unknown slots | 4 TaskManagers, 4 slots each = 16 parallel operators. Parallelism = partition count. |
| Redis | Single instance | Redis Cluster (3 masters). Feature keys distribute evenly by symbol hash. |
| ClickHouse | Single node | ReplicatedMergeTree, 3-node cluster. Shard by symbol hash. |
| Ingestion | 1 instance | 3 instances, each subscribing to subset of symbols. |

### Partitioning Strategy Evolution

**Current:** `ticks` topic with 6 partitions, default partitioner (round-robin or key-based).

**At 10×:** Partition by symbol hash → guarantees per-symbol ordering. Flink parallelism = partition count for optimal allocation.

**At 100×:** Introduce sub-partitioning. High-volume symbols (BTC, ETH) get dedicated partitions. Low-volume symbols coalesce. Custom partitioner: `partition = (symbol == "BTCUSDT") ? 0 : hash(symbol) % (numPartitions - reservedPartitions) + reservedPartitions`.

### Handling Hot Keys (BTC/ETH Skew)

Problem: BTCUSDT generates 60-80% of traffic. Single Flink operator handles all BTC events → bottleneck.

Solutions:
1. **Split windows by sub-key:** Add synthetic salt: `BTC-0`, `BTC-1`, ..., `BTC-3`. Merge results in a downstream operator.
2. **Local pre-aggregation:** Use a `ProcessFunction` to pre-aggregate per-subtask before keyed window.
3. **Separate pipelines:** Dedicated Flink job for BTC with higher parallelism.

Trade-off: Solution 1 adds complexity + merge step. Solution 2 may lose event-time guarantees. Solution 3 increases ops burden.

**Recommended:** Solution 1 (key-splitting) — maintains correctness, adds one reduce step.

### State Size Growth in Flink

Current state per window per symbol:
- `FeatureAccumulator`: 5 doubles + 1 long = 48 bytes
- 12 overlapping windows × 3 symbols = 36 accumulators = ~1.7 KB

At 1000 symbols × 12 windows = 12,000 accumulators = ~576 KB. Fits easily in memory.

At 100,000 symbols: ~5.7 MB state. Still fine for RocksDB.

**Real concern:** Checkpoint size scales with parallelism × state per subtask. Incremental checkpoints (enabled via `EmbeddedRocksDBStateBackend(true)`) only ship deltas. At 100K symbols with 5s checkpoints → checkpoint size ~100KB-1MB (only changed accumulators).

---

## 5. Performance Analysis

### End-to-End Latency Breakdown

```
Component                          Typical Latency
─────────────────────────────────────────────────
Binance WS → Ingestion parse       5-15ms (network + JSON parse)
Avro serialize + Kafka produce      2-5ms (linger.ms=50, batch)
Kafka broker write + replicate      3-10ms
Flink source poll                   50-200ms (fetch interval)
Watermark delay                     2000ms (bounded OOO)
Window computation                  <1ms (incremental accumulator)
Redis sink (batch + pipeline)       1-5ms (batch 50, flush 1s)
Feature API read                    <1ms (Redis GET)
─────────────────────────────────────────────────
TOTAL (best case)                   ~2.1s
TOTAL (dominated by)                Watermark delay (2s)
```

### Bottlenecks (ranked)

1. **Watermark delay (2s):** Fundamental correctness trade-off. Cannot reduce without risking dropped late events.
2. **Kafka produce batching (50ms linger):** Trades throughput for latency. Reduce to 5ms for faster ingestion at cost of smaller batches.
3. **Redis flush interval (1s):** Features buffered up to 1s before reaching online store. Reduce to 200ms at cost of more Redis round-trips.
4. **Flink source fetch interval:** Controlled by Kafka consumer `fetch.min.bytes` and `fetch.max.wait.ms`.
5. **Sliding window slide interval (5s):** Features only emitted every 5s regardless of event rate.

### Optimization Strategies

| Strategy | Latency Reduction | Trade-off |
|----------|-------------------|-----------|
| Reduce watermark to 500ms | -1.5s | May drop more late events |
| Reduce Redis flush to 200ms | -800ms | 5× more Redis round-trips |
| Reduce Kafka linger to 5ms | -45ms | Smaller batches, more broker load |
| Tumbling 5s windows | -2s (no watermark wait for latest) | Jumpier features |
| Direct process function (no window) | -2s+ | Lose event-time correctness |

---

## 6. Extension Questions

### How to Support Multiple Models

Current: Strategy interface (`MeanReversion`, `Momentum`) selected via query param.

Extension:
1. **Model Registry:** Deploy models as versioned artifacts (e.g., `/models/mean-reversion/v2`)
2. **Feature routing:** Feature Service routes to model based on symbol config
3. **A/B testing:** Serve both strategies simultaneously, log decisions for comparison
4. **ML models:** Add ONNX Runtime or TensorFlow Serving as strategy implementations. Feature vector → model inference → signal.

Implementation:
```
Strategy interface stays. Add:
- OnnxStrategy implements Strategy (loads .onnx model)
- StrategyRouter: maps (symbol, experiment_group) → Strategy
- Shadow mode: run new model alongside, log but don't act
```

### Feature Versioning Strategy

Current: `schema_version` field in Avro schema. BACKWARD compatibility.

Full strategy:
1. **Schema version in data:** Every record carries its version. Consumers handle multiple versions.
2. **Feature store versioning:** Redis key includes version: `feature:v2:BTCUSDT`. Old and new run in parallel during migration.
3. **Offline store:** ClickHouse table per version or version column + materialized view.
4. **Compatibility matrix:** Document which model versions require which feature versions.
5. **Deprecation flow:** Mark old version deprecated → drain consumers → remove after grace period.

### Online Training Integration

Architecture:
```
Redis (features) → Feature Logger → Kafka "training-data" topic
                                           ↓
                                    Model Trainer (consumes features + outcomes)
                                           ↓
                                    Model Registry (versioned weights)
                                           ↓
                                    Feature Service (hot-reload model)
```

Key concerns:
- **Label delay:** Trading outcome (profit/loss) known only after position closes (minutes to hours)
- **Feature-label join:** Join features with delayed labels by (symbol, timestamp) in a stream join or batch job
- **Model staleness:** Retrain on rolling 24h window, deploy every hour
- **Feedback loop:** Model actions affect market → distribution shift

### Multi-Region Deployment

| Component | Strategy |
|-----------|----------|
| Kafka | MirrorMaker 2 / Confluent Cluster Linking. Active-passive or active-active with conflict resolution. |
| Flink | One active region processes. Standby reads from mirrored topic. Failover = start standby from checkpoint. |
| Redis | Redis Cluster with cross-region replication (CRDT-based or active-passive). |
| ClickHouse | ReplicatedMergeTree with cross-datacenter ZooKeeper. |
| API | Global load balancer routes to nearest region. Stale reads acceptable (features refresh every 5s). |

Latency concern: Market data originates from one exchange. Multi-region adds WAN latency before processing. Solution: Process in region closest to exchange, replicate results.

---

## 7. Common Interview Questions

### System Design (5)

1. **"Walk me through what happens when a trade arrives from Binance until a signal is served to a client."**
   - Tests: full pipeline understanding, data flow, latency awareness

2. **"Why did you choose a sliding window instead of a session window or continuous query?"**
   - Tests: window semantics understanding, trade-off reasoning

3. **"How would you modify this system to support 10,000 symbols instead of 3?"**
   - Tests: scaling reasoning, hot-key handling, state management

4. **"What happens to your feature freshness if Binance stops sending data for 5 minutes?"**
   - Tests: watermark idleness, TTL awareness, signal staleness handling

5. **"How do you ensure that features computed during replay match features computed during live?"**
   - Tests: event-time correctness, deterministic processing, schema versioning

### Debugging (5)

6. **"Your features suddenly show 0.0 volatility for all symbols. How do you debug?"**
   - Root causes: watermark stall (no events advancing), accumulator bug (count < 2), Redis TTL expired, Flink checkpoint restored to empty state

7. **"The consistency-checker reports 15% data loss. Walk me through your investigation."**
   - Check: ClickHouse flush failures, DLQ volume, Flink backpressure, checkpoint failures, Kafka consumer lag

8. **"Feature API latency spikes to 500ms periodically. What's causing it?"**
   - Likely: Redis persistence (RDB/AOF fork), GC pauses, circuit breaker half-open probes, connection pool exhaustion

9. **"Flink checkpoints are timing out (>60s). Diagnosis?"**
   - Check: state size growth, RocksDB compaction, backpressure (downstream sink blocking), network between JM/TM, GC

10. **"You're seeing duplicate features in ClickHouse after a Flink restart. Why?"**
    - Expected behavior: at-least-once sink. Events between last checkpoint and crash are reprocessed. ClickHouse doesn't deduplicate. Solution: ReplacingMergeTree or dedup query.

### Trade-offs (5)

11. **"Why not use Kafka Streams instead of Flink?"**
    - Kafka Streams: simpler deployment (library, not cluster), but lacks Flink's advanced windowing, RocksDB incremental checkpoints, and exactly-once across multiple sinks.

12. **"Why write to both Redis and ClickHouse from Flink instead of having ClickHouse read from a Kafka features topic?"**
    - Flink dual-write avoids extra hop + consumer. Trade-off: coupling. Alternative architecture: Flink → Kafka `features` → (Redis consumer + ClickHouse consumer) gives better decoupling at cost of another consumer group to manage.

13. **"Your Redis has 300s TTL. What if Flink is down for 6 minutes?"**
    - Features expire. API returns empty or fallback (stale from before outage). Acceptable because a 6-minute-old feature is worse than no feature for trading. Client should check staleness.

14. **"Why Avro over Protobuf or JSON?"**
    - Avro: compact binary, schema evolution with Registry, backward/forward compatibility enforcement. Protobuf: similar but no centralized registry (needs buf.build). JSON: human-readable but no schema enforcement, 3-5× larger.

15. **"Why RocksDB state backend instead of HashMapStateBackend?"**
    - HashMap: faster but bounded by JVM heap. State spills to disk with RocksDB—necessary if key space grows. With 3 symbols it's overkill, but with 1000+ symbols it's mandatory.

### Real-World Scenarios (5)

16. **"A new symbol is added. What changes?"**
    - Config change in ingestion service (add to BINANCE_SYMBOLS). No Flink redeploy needed—new key appears automatically. Add to validation/quality config. Zero downtime.

17. **"Binance changes their WebSocket payload format. How do you handle it?"**
    - Update ingestion service parser. If schema changes: register new Avro version (must be backward compatible). Flink continues with old+new records via union types/defaults.

18. **"You need to backfill 30 days of features for a new model. Strategy?"**
    - Use backtest-service in MAX_THROUGHPUT mode. Replay 30 days of historical data to Kafka. Flink processes at full speed. ClickHouse receives backfilled features. Redis only keeps latest (ephemeral).

19. **"A rogue trade with price=0 corrupts your SMA. How do you prevent this?"**
    - Quality-service detects anomalies (SMA out of range). Prevention: Add validation in ingestion service (reject price ≤ 0). Add outlier detection in Flink (z-score filter before accumulator).

20. **"Your team wants to add a 5-minute SMA alongside the 1-minute SMA. Impact?"**
    - Add parallel window operator: `SlidingEventTimeWindows.of(Time.minutes(5), Time.seconds(5))`. State doubles. Redis key structure: `feature:1m:BTCUSDT`, `feature:5m:BTCUSDT`. Feature API returns both. Checkpoint size increases.

---

## 8. Weaknesses & Limitations

### Not Production-Ready

| Gap | Impact | Fix |
|-----|--------|-----|
| **Single Kafka broker** | No fault tolerance for messaging layer | 3+ brokers, replication factor 3 |
| **No authentication/authorization** | API is open, no tenant isolation | Add OAuth2 / API keys + RBAC |
| **Redis single instance** | SPOF for serving layer | Redis Sentinel or Cluster |
| **No TLS** | Data in transit is unencrypted | mTLS between services |
| **Flink sink not transactional** | Duplicates in ClickHouse, potential gaps in Redis | Two-phase commit sink or Kafka intermediate topic |
| **In-memory DLQ** | Dead letters lost on restart | Persist DLQ to Kafka (already done) + alerting |
| **No rate limiting on API** | Vulnerable to DoS | Add Spring Cloud Gateway or rate limit filter |
| **No end-to-end integration tests** | Regressions undetected | Testcontainers-based pipeline test |

### Architectural Limitations

1. **At-least-once to external sinks:** Cannot achieve exactly-once to Redis/ClickHouse without 2PC or transactional connectors. Current mitigation (idempotent SET) works but is application-level.

2. **Watermark coupling:** All symbols share one watermark. If BTC goes silent, ETH features are delayed. Fix: per-key watermarks (Flink doesn't natively support this without workarounds).

3. **Sliding window state explosion:** 12 windows per key. At 100K symbols × 12 windows = 1.2M state entries. Not a problem with current accumulator size but limits adding per-event state.

4. **No exactly-once Kafka sink:** Features aren't published to a `features` topic with transactional guarantees. Downstream consumers of features topic would see duplicates.

5. **Clock-wall dependency in quality checks:** Drift detection compares to rolling historical mean—but during market volatility (e.g., flash crash), legitimate rapid changes would trigger false drift alerts.

6. **No backpressure signaling to source:** If Flink is slow, Kafka consumer lag grows but Binance keeps sending. No mechanism to signal "slow down" to the exchange.

### How to Improve Further

| Priority | Improvement |
|----------|-------------|
| P0 | Multi-broker Kafka + replication factor 3 |
| P0 | Redis Sentinel/Cluster for HA |
| P0 | TLS everywhere + API authentication |
| P1 | Transactional Kafka sink for features topic |
| P1 | Testcontainers integration tests |
| P1 | ClickHouse ReplacingMergeTree for dedup |
| P2 | Per-key watermark advancement |
| P2 | Feature versioning in Redis (multi-version serving) |
| P2 | Helm charts replacing raw K8s YAMLs |
| P3 | ML model serving integration (ONNX) |
| P3 | Multi-region active-passive failover |

---

## 9. Key Talking Points Summary

**When explaining this system, emphasize:**

1. **Correctness first:** Event-time semantics ensure features are correct under replay, late events, and failure recovery.
2. **Incremental computation:** O(1) accumulator (running sums) avoids storing individual events in state.
3. **Separation of concerns:** Online (Redis) vs offline (ClickHouse) with consistency validation bridge.
4. **Observable:** End-to-end latency tracking (ingestion_timestamp propagated), Prometheus metrics at every stage, Grafana dashboards.
5. **Failure-aware:** Circuit breaker + fallback for reads, retry + backoff for writes, chaos testing for validation.
6. **Schema-safe:** Avro + Schema Registry + BACKWARD enforcement prevents breaking changes from reaching production.
7. **Deterministic replay:** Same data + same code = same features, regardless of wall-clock time. Enables backtesting and debugging.
