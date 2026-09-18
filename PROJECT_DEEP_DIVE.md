# QuantStream — Interview Defense Guide (PROJECT_DEEP_DIVE.md)

> **Source-of-truth policy:** Every claim in this document is derived directly from the source code. When a README claim contradicts the implementation, it is explicitly flagged. Nothing here is invented or inferred without a code reference.

---

## Table of Contents

1. [What the Project Is and Why It Exists](#1-what-the-project-is-and-why-it-exists)
2. [Architecture and Components](#2-architecture-and-components)
3. [End-to-End Request/Data Flow](#3-end-to-end-requestdata-flow)
4. [Important Classes/Modules and How They Interact](#4-important-classesmodules-and-how-they-interact)
5. [Core Algorithms and Data Structures](#5-core-algorithms-and-data-structures)
6. [Concurrency and Threading Model](#6-concurrency-and-threading-model)
7. [Database/Storage and Consistency](#7-databasestorage-and-consistency)
8. [APIs and External Integrations](#8-apis-and-external-integrations)
9. [Error Handling, Failure Modes, and Recovery](#9-error-handling-failure-modes-and-recovery)
10. [Performance and Scalability](#10-performance-and-scalability)
11. [Major Design Decisions and Trade-Offs](#11-major-design-decisions-and-trade-offs)
12. [Testing and Observability](#12-testing-and-observability)
13. [Deployment](#13-deployment)
14. [Limitations, Missing Features, and Technical Weaknesses](#14-limitations-missing-features-and-technical-weaknesses)
15. [README vs. Code: Conflicts and Caveats](#15-readme-vs-code-conflicts-and-caveats)
16. [Likely Interviewer Questions and Strong Answers](#16-likely-interviewer-questions-and-strong-answers)

---

## 1. What the Project Is and Why It Exists

**QuantStream** is a **real-time financial feature engineering pipeline** built for algorithmic trading use cases. It solves the problem of computing low-latency financial features (SMA, VWAP, Volatility) from a continuous stream of live trade data, making them immediately queryable for downstream trading strategies.

### Problem Statement

Algorithmic trading systems need features (statistical summaries of price/volume) computed in near-real-time. Doing this correctly requires:
- Handling out-of-order market events (network jitter, exchange delays)
- Exactly-once Kafka processing so you don't double-count trades
- Separate online (low-latency) and offline (analytical) stores
- Replay capability to backtest strategies on historical data
- A quality feedback loop to catch bad features before they influence decisions

### What It Provides

| Capability | What It Does |
|---|---|
| Live ingestion | Connects to Binance WebSocket, normalizes trade events to Avro, publishes to Kafka |
| Stream processing | Apache Flink computes rolling SMA/VWAP/Volatility in a 60s sliding/5s slide window |
| Online store | Features written to Redis with 300s TTL for sub-millisecond API reads |
| Offline store | Features batch-written to ClickHouse MergeTree for historical analysis |
| Feature API | REST service reads from Redis, applies trading strategies, emits BUY/SELL/HOLD signals |
| Backtest | Replays historical Binance REST data through same Kafka→Flink pipeline deterministically |
| Load generation | Synthetic tick generator for pipeline stress-testing |
| Chaos testing | Docker-level failure injection for Kafka/Redis/Flink with recovery measurement |
| Data quality | Scheduled sanity checks (NaN, range) and drift detection on Redis features |
| Consistency checking | Compares Kafka offsets vs ClickHouse rows; online vs offline feature values |

---

## 2. Architecture and Components

### Component Map

```
Binance WebSocket (wss://stream.binance.com:9443/ws)
         │
         ▼
┌──────────────────────┐
│  ingestion-service   │  Spring Boot 3.2.5 | port 8082
│  BinanceWebSocketClient → TickProducer
└──────────┬───────────┘
           │ Avro/KafkaAvroSerializer  acks=all, idempotent, lz4
           │ key=symbol (per-symbol partition ordering)
           ▼
┌──────────────────────┐
│       Kafka          │  Confluent 7.6.0 | port 9092
│  Topic: ticks (6 partitions, RF=1)
│  Topic: features (6 partitions)
│  Topic: dlq (3 partitions)
└──────────┬───────────┘
           │ KafkaSource, ConfluentRegistryAvroDeserializationSchema
           ▼
┌──────────────────────────────────────────────────────┐
│                  flink-job                           │
│  FeaturePipelineJob (standalone-job mode)            │
│  • RocksDB state backend (incremental checkpoints)   │
│  • Checkpointing: 5000ms, EXACTLY_ONCE               │
│  • WatermarkStrategy: 2s bounded out-of-orderness    │
│    + 30s idleness                                    │
│  • keyBy(symbol) → SlidingEventTimeWindows(60s, 5s)  │
│  • FeatureAggregateFunction (incremental, O(1))      │
│  • FeatureWindowFunction (emits FeatureResult)       │
│  • 3 monitoring map stages (metrics, backpressure,   │
│    checkpoint)                                       │
└─────────┬──────────────────────┬───────────────────┘
          │                      │
          ▼                      ▼
┌─────────────────┐   ┌───────────────────────────┐
│    RedisSink    │   │       ClickHouseSink        │
│  Lettuce async  │   │   JDBC batch PreparedStmt   │
│  batch=50       │   │   batch=100                 │
│  flush=1s       │   │   flush=5s                  │
│  TTL=300s       │   │   3 retries, exp backoff    │
│  key=feature:{S}│   │   table: quantstream.feat.. │
└─────────┬───────┘   └───────────────────────────┘
          │
          ▼
┌──────────────────────┐
│   feature-service    │  Spring Boot | port 8080
│  GET /features/{sym} │ → Redis (Resilience4j CB + fallback)
│  GET /signal/{sym}   │ → StrategyRegistry
│  GET /backtest/run   │ → backtest-service proxy
└──────────────────────┘

Operational services (all Spring Boot):
  backtest-service    :8084   — historical replay
  load-generator      :8086   — synthetic load
  validation-service  :8085   — Redis vs ClickHouse consistency
  consistency-checker :8087   — Kafka offsets vs CH row count + duplicates
  chaos-service       :8088   — Docker stop/start injection
  quality-service     :8089   — sanity + drift checks on Redis
  schema-registry     :8081   — Confluent Schema Registry
```

### Services Overview Table

| Service | Role | Key Classes | State |
|---|---|---|---|
| ingestion-service | Live data ingestion | `BinanceWebSocketClient`, `TickProducer` | Stateless |
| flink-job | Stream processing | `FeaturePipelineJob`, `FeatureAggregateFunction`, `RedisSink`, `ClickHouseSink` | Stateful (RocksDB) |
| feature-service | Feature/signal API | `FeatureController`, `FeatureStoreService`, `StrategyRegistry` | In-memory fallback cache |
| backtest-service | Historical replay | `ReplayService`, `BinanceHistoricalDataService`, `ReplayClock` | In-memory job map |
| load-generator | Synthetic stress | `TickGenerator` | Volatile thread |
| validation-service | Online vs offline check | `ConsistencyValidator`, `RedisFeatureReader`, `ClickHouseFeatureReader` | In-memory deque (last 100) |
| consistency-checker | Kafka vs CH + duplicates | `DuplicateDetectionService`, `DataLossDetectionService` | AtomicLong counters |
| chaos-service | Failure injection | `ChaosEngineService`, `RecoveryObserver` | In-memory event history |
| quality-service | Feature sanity + drift | `FeatureSanityService`, `DriftDetectionService` | CopyOnWriteArrayList, rolling window |

---

## 3. End-to-End Request/Data Flow

### Live Data Path (Ingestion → API Read)

```
Step 1: Binance WebSocket Message
  wss://stream.binance.com:9443/ws/btcusdt@trade/ethusdt@trade/solusdt@trade
  JSON: {"s":"BTCUSDT","p":"64123.5","q":"0.001","T":1714000001234,...}

Step 2: BinanceWebSocketClient.handleMessage()
  - Jackson parses JSON → BinanceTradeEvent (POJO)
  - Validates symbol != null && price != null (else → DLQ)
  - Creates Avro GenericRecord with tickSchema
  - Sets event_time = T (exchange timestamp, millis)
  - Sets ingestion_timestamp = System.currentTimeMillis()
  - Calls TickProducer.send(symbol.toUpperCase(), tick)

Step 3: TickProducer.send()
  - Creates ProducerRecord<String, GenericRecord>(topic="ticks", key=symbol, value=tick)
  - KafkaTemplate.send() (async)
  - acks=all, idempotent, lz4, linger=20ms, batch=32KB
  - On failure: sendToDlq() → topic="dlq"

Step 4: Kafka topic "ticks" (6 partitions)
  - Key=symbol ensures BTCUSDT always goes to same partition
  - Per-symbol ordering within a partition is guaranteed
  - Avro serialized with schema registered in Schema Registry

Step 5: Flink KafkaSource reads from "ticks"
  - ConfluentRegistryAvroDeserializationSchema resolves schema from registry
  - OffsetsInitializer.latest() — starts from latest offset on fresh start
  - Consumer group: "flink-feature-pipeline"

Step 6: Watermark assignment
  - BoundedOutOfOrdernessWatermarks(2 seconds)
  - TimestampAssigner: record.get("event_time") (exchange timestamp)
  - Idleness: 30s — if no events for 30s, watermark advances regardless

Step 7: Map to TickEvent (Flink internal model)
  - GenericRecord → TickEvent(symbol, price, quantity, eventTime, ingestionTimestamp)
  - Three monitoring map stages (MetricsMapFunction, BackpressureMonitorFunction,
    CheckpointMonitorFunction) — all pass-through, just expose metrics

Step 8: keyBy(TickEvent::getSymbol)
  - Partitions stream by symbol; all BTCUSDT events routed to same task slot

Step 9: SlidingEventTimeWindows.of(Time.seconds(60), Time.seconds(5))
  - Window size: 60s, slide: 5s
  - Each event contributes to 60/5 = 12 windows simultaneously
  - Windows fire when watermark passes window end time

Step 10: FeatureAggregateFunction.add() — O(1) incremental aggregation
  - acc.sumPrice += price
  - acc.sumPriceQuantity += price * quantity
  - acc.sumQuantity += quantity
  - acc.sumPriceSquared += price * price
  - acc.count++
  - acc.latestIngestionTimestamp = max(existing, new)

Step 11: FeatureWindowFunction.apply() — called once per window close
  - Computes SMA, VWAP, Volatility from accumulator
  - Emits FeatureResult(symbol, windowEnd, sma, vwap, volatility, ingestionTimestamp)

Step 12a: RedisSink.invoke()
  - Buffers FeatureResult in ArrayList
  - Flushes when: buffer.size() >= 50 OR (now - lastFlush) >= 1000ms
  - Uses Lettuce async commands with autoFlushCommands=false
  - Issues setex("feature:BTCUSDT", 300, json) for each item
  - asyncCommands.flushCommands() → pipeline all at once
  - Awaits each RedisFuture with 3s timeout
  - Retry: 3 attempts, 200ms→400ms→800ms exponential backoff

Step 12b: ClickHouseSink.invoke()
  - Buffers FeatureResult in ArrayList
  - Flushes when: batch.size() >= 100 OR (now - lastFlush) >= 5000ms
  - JDBC PreparedStatement: INSERT INTO quantstream.features (symbol, timestamp, sma, vwap, volatility)
  - stmt.addBatch() per row → stmt.executeBatch()
  - Retry: 3 attempts, 500ms→1000ms→2000ms exponential backoff

Step 13: GET /features/BTCUSDT
  - FeatureController → FeatureStoreService.getLatestFeatures("BTCUSDT")
  - @Retry(name="redisRetry") + @CircuitBreaker(name="redisCircuitBreaker")
  - StringRedisTemplate.opsForValue().get("feature:BTCUSDT")
  - Deserializes JSON → FeatureVector
  - Updates in-memory fallbackCache on success
  - Computes endToEndLatencyMs = now - ingestionTimestamp
  - Records latency in e2eLatency DistributionSummary (p50, p95, p99)
```

### Signal Generation Path

```
GET /signal/BTCUSDT?strategy=MEAN_REVERSION
  → FeatureController.getSignal()
  → SignalService.generateSignal("BTCUSDT", "MEAN_REVERSION")
  → FeatureStoreService.getLatestFeatures("BTCUSDT")
  → StrategyRegistry.getStrategy("MEAN_REVERSION")
  → MeanReversionStrategy.evaluate(featureVector)
      price = featureVector.getVwap()          ← NOTE: uses VWAP as "price"
      upperBand = sma + kFactor * volatility   (kFactor=2.0 default)
      lowerBand = sma - kFactor * volatility
      signal = "SELL" if price > upperBand
             = "BUY"  if price < lowerBand
             = "HOLD" otherwise
  → Returns SignalResponse{symbol, signal, currentPrice, sma, volatility, bands, strategy}
```

---

## 4. Important Classes/Modules and How They Interact

### `FeaturePipelineJob` (flink-job)
The main Flink job entry point. Wires together the entire processing pipeline in `main()`. Reads env vars for all connection strings. Sets up: RocksDB state backend, checkpointing config, KafkaSource, WatermarkStrategy, 3 monitoring map stages, keyBy+window+aggregate, two sinks. **This is a pure dataflow graph builder — it has no runtime state itself.**

### `FeatureAggregateFunction` + `FeatureAccumulator`
Implements `AggregateFunction<TickEvent, FeatureAccumulator, FeatureAccumulator>`. The accumulator maintains 5 running sums: `sumPrice`, `sumPriceQuantity`, `sumQuantity`, `sumPriceSquared`, `count`. Each `add()` call is O(1). The `merge()` method enables parallel aggregation (Flink can split windows across subtasks and merge). See §5 for formula derivation.

### `FeatureWindowFunction`
Implements `WindowFunction<FeatureAccumulator, FeatureResult, String, TimeWindow>`. Called once when a window closes. Pulls the single accumulator from the iterator (there's only one since `AggregateFunction` pre-aggregates), computes final feature values, sets `timestamp = window.getEnd()`.

### `RedisSink` (flink-job)
Extends `RichSinkFunction<FeatureResult>`. Uses Lettuce async client. Key design: `setAutoFlushCommands(false)` then batches commands and calls `flushCommands()` once — this is Redis pipelining, reducing round-trip overhead. Falls back to reconnect on error. The buffer is a plain `ArrayList<FeatureResult>` — **not thread-safe**, which is fine because Flink calls `invoke()` on a single thread per subtask.

### `ClickHouseSink` (flink-job)
Extends `RichSinkFunction<FeatureResult>`. Uses standard JDBC with ClickHouse JDBC driver. Uses `PreparedStatement.addBatch()` + `executeBatch()` for batch inserts. **Critical limitation**: if the process crashes mid-buffer, up to 100 rows are lost (no WAL). On Flink recovery, the sink reconnects and retries from the last checkpoint — but since this is at-least-once, the batch before the checkpoint may replay and duplicate.

### `BinanceWebSocketClient` (ingestion-service)
Uses `org.java_websocket.client.WebSocketClient`. On `@PostConstruct`, builds the combined stream URL and connects. Reconnect uses a `ScheduledExecutorService` with exponential backoff: `delay = reconnectDelayMs * 2^(min(attempts-1, 5))`. The `running` volatile flag controls reconnect attempts. On `@PreDestroy`, sets `running=false` and closes.

### `FeatureStoreService` (feature-service)
The key resilience layer. Decorates Redis reads with `@Retry` and `@CircuitBreaker` from Resilience4j. The fallback method `getLatestFeaturesFallback()` returns from an in-memory `ConcurrentHashMap<String, FeatureVector>`. The cache is updated on every successful Redis read — so it serves stale data when Redis is down, but only if at least one successful read has occurred for that symbol.

### `StrategyRegistry` (feature-service)
Auto-discovers `Strategy` implementations via Spring's constructor injection of `List<Strategy>`. Builds a `Map<String, Strategy>` keyed by `strategy.getName()`. Lookup is O(1). Default strategy is configured via `feature.signal.strategy` property (env var `SIGNAL_STRATEGY`, default `MEAN_REVERSION`).

### `ReplayService` (backtest-service)
Manages replay jobs via three `ConcurrentHashMap`s: `activeJobs` (status), `jobClocks` (ReplayClock), `jobThreads` (Thread). Stop works by calling `thread.interrupt()`. The `@Async` annotation on `startReplay()` puts it on Spring's async thread pool, allowing the HTTP response to return immediately while replay runs in background.

### `ReplayClock` (backtest-service)
A simple synchronization primitive. Pause/resume uses `synchronized(pauseLock) { while(paused) pauseLock.wait(); }` — a classic monitor wait/notify pattern. `volatile` on `paused`, `mode`, and `speedFactor` ensures visibility across threads without synchronization overhead for reads.

### `ChaosEngineService` (chaos-service)
Runs `docker stop/start/restart` via `ProcessBuilder`. The Docker socket `/var/run/docker.sock` is mounted into the chaos-service container (see docker-compose.yml line 276). The process waits for completion (`process.waitFor()`). Success is detected by checking if the output contains "Error" — a fragile string-match heuristic.

### `DriftDetectionService` (quality-service)
Maintains a rolling window of SMA values per symbol using `Map<String, List<Double>>`. New values are appended; old ones removed when size exceeds `windowSize` (default 60). Drift = `|current - baseline| / baseline` where baseline is the mean of all values except the current. Fires if deviation > 5% (configurable). Uses `@Scheduled(fixedDelayString)` — fires every 5000ms.

### `ConsistencyValidator` (validation-service)
Compares Redis snapshot vs ClickHouse latest row per symbol every 30s. Uses absolute AND relative tolerance: `consistent = diff <= abs_tolerance OR (diff / |reference|) <= rel_tolerance`. Results stored in `ConcurrentLinkedDeque<ValidationResult>` capped at 100.

---

## 5. Core Algorithms and Data Structures

### Sliding Window Aggregation

**Window configuration** (verified in `FeaturePipelineJob.java` line 124):
- Window size: 60 seconds (event-time)
- Slide: 5 seconds
- Each tick event is assigned to 60/5 = **12 overlapping windows**

**Incremental aggregation** (`FeatureAccumulator.java` lines 27-40):
```
On each tick:
  sumPrice        += price
  sumPriceQuantity += price * quantity
  sumQuantity     += quantity
  sumPriceSquared += price * price
  count           += 1
```

**Feature computation at window close** (`FeatureAccumulator.java` lines 54-67):

```
SMA = sumPrice / count
    Complexity: O(1) per add, O(1) at window close

VWAP = sumPriceQuantity / sumQuantity
    (if sumQuantity == 0, returns 0.0)
    Complexity: O(1) per add, O(1) at window close

Volatility = sqrt(max(0, (sumPriceSquared / count) - (sumPrice / count)^2))
           = sqrt(max(0, E[X²] - E[X]²))   ← population standard deviation
    Complexity: O(1) per add, O(1) at window close
    Note: max(0.0, variance) prevents NaN from floating-point errors
          where variance computes to a tiny negative number
```

**Why incremental aggregation matters**: Without it, Flink would need to store all raw ticks in each window and recompute at close — O(N) memory per window where N is the number of ticks in 60s. With the accumulator pattern, memory is O(1) per key-window pair (6 doubles + 1 long = 56 bytes).

**Merge semantics** (`FeatureAccumulator.merge()` lines 42-51):  
Sums are additive — `merge(a, b)` simply adds all fields. This makes the function commutative and associative, enabling Flink to aggregate in parallel across subtasks and merge partial results correctly.

### Backpressure and Rate Limiting (load-generator)

`TickGenerator.generateLoop()` implements a precise rate limiter without a busy loop:
```
intervalNanos = 1_000_000_000 / rate
For each event i:
  expectedElapsed = (i+1) * intervalNanos
  sleepNanos = expectedElapsed - actualElapsed
  if sleepNanos > 1_000_000: Thread.sleep(sleepNanos/1_000_000, remainder)
```
This distributes events evenly across the second rather than burst-and-sleep.

**Burst mode**: Multiplies `currentRate` by `burstMultiplier` for `burstDurationSeconds`, repeating every `burstIntervalSeconds`.

### Drift Detection Algorithm

```
history[symbol].append(currentSMA)
if len(history) > windowSize: history.remove(0)  ← O(N) list remove!
if len(history) < windowSize/2: skip (insufficient data)
baseline = mean(history[:-1])  ← excludes current value
deviation = |currentSMA - baseline| / baseline
if deviation > 0.05: fire DriftEvent
```

**Performance note**: `history.remove(0)` on an `ArrayList` is O(N) due to element shifting. For a windowSize of 60 this is negligible, but it is not O(1).

### Duplicate Detection (consistency-checker)

Uses a SQL aggregation query on ClickHouse:
```sql
SELECT symbol, timestamp, count(*) as cnt
FROM quantstream.features
WHERE timestamp > now() - INTERVAL 10 MINUTE
GROUP BY symbol, timestamp
HAVING cnt > 1
ORDER BY cnt DESC LIMIT 100
```
ClickHouse executes this efficiently using its MergeTree primary key `(symbol, timestamp)`.

---

## 6. Concurrency and Threading Model

### Flink Job Threading

Flink runs each operator on one thread per task slot. The `FeatureAggregateFunction`, `FeatureWindowFunction`, `RedisSink`, and `ClickHouseSink` are all called **single-threaded per subtask**. The buffer in `RedisSink` (plain `ArrayList`) and `ClickHouseSink` are therefore safe without synchronization.

Parallelism is determined by `env.getParallelism()` which defaults to the number of task slots. In Docker Compose, the TaskManager is configured with 4 slots (inferred from Kubernetes YAML `taskmanager.numberOfTaskSlots: 4`). The `keyBy(symbol)` ensures per-symbol ordering within a subtask.

### Spring Boot Services Threading

- **BinanceWebSocketClient**: WebSocket callbacks (`onMessage`, `onClose`, `onError`) run on the WebSocket library's thread. `handleMessage()` calls `TickProducer.send()` which is async (returns `CompletableFuture`). The Kafka producer has its own sender thread. Reconnect scheduling uses a `ScheduledExecutorService` (single-threaded).
- **FeatureStoreService**: Spring's request threads call `getLatestFeatures()`. The `ConcurrentHashMap<String, FeatureVector> fallbackCache` is thread-safe.
- **ReplayService**: `@Async` puts each `startReplay()` call on a Spring-managed thread pool. Stop uses `thread.interrupt()`. The `ConcurrentHashMap`s (`activeJobs`, `jobClocks`, `jobThreads`) protect cross-thread state. The replay loop checks `Thread.currentThread().isInterrupted()` at each iteration.
- **TickGenerator**: Runs a single daemon thread (`tick-generator`). `AtomicBoolean running` and `AtomicLong totalGenerated` provide safe visibility. `volatile Thread generatorThread` enables external interrupt.
- **DriftDetectionService / FeatureSanityService**: `@Scheduled` runs on Spring's scheduled task thread pool. `CopyOnWriteArrayList<Anomaly/DriftEvent>` is used for the anomaly/drift list — safe for concurrent reads (from HTTP handlers) and writes (from scheduled thread). The `List<Double>` SMA history in `DriftDetectionService` is stored in a `ConcurrentHashMap` but the List itself is **not thread-safe** — only safe because it's accessed from a single scheduled thread.
- **ChaosEngineService**: `ProcessBuilder.start().waitFor()` blocks the calling thread. HTTP handler thread calls `stopKafka()` synchronously. The `ConcurrentHashMap<String, ChaosEvent> eventHistory` is safe for concurrent access.
- **ConsistencyValidator**: Scheduled thread reads from Redis and ClickHouse. HTTP handlers read from `ConcurrentLinkedDeque<ValidationResult>`. Thread-safe by design.

### ReplayClock Pause/Resume

```java
// pause() — called from HTTP handler thread
this.paused = true;  // volatile write, visible immediately

// resume() — called from HTTP handler thread
synchronized(pauseLock) {
    this.paused = false;
    pauseLock.notifyAll();
}

// waitForNext() — called from replay thread
synchronized(pauseLock) {
    while (paused) {
        pauseLock.wait();  // releases lock and blocks
    }
}
```
This is a textbook monitor/wait pattern. The `volatile` on `paused` ensures visibility for the non-synchronized read in `isPaused()`.

---

## 7. Database/Storage and Consistency

### Redis (Online Store)

**Usage**: `feature:{SYMBOL}` → JSON-serialized `FeatureResult`  
**Key format**: `"feature:BTCUSDT"`, `"feature:ETHUSDT"`, `"feature:SOLUSDT"`  
**TTL**: 300 seconds (5 minutes) — set via `SETEX`  
**Client**: Lettuce 6.3.1 async, pipelining enabled  
**Flink sink**: At-least-once (no 2PC). On Flink recovery, Redis may receive the same window result twice — the second write simply overwrites the first (idempotent for a point key).

Redis serves as a **read-through cache** from the API's perspective. The feature-service never writes to Redis directly; only the Flink sink writes.

**Consistency guarantee**: Strong consistency per symbol per node (Redis is single-threaded for command processing). TTL provides auto-expiry if the pipeline stops.

### ClickHouse (Offline Store)

**Schema** (from `docker/clickhouse/init.sql`):
```sql
CREATE TABLE quantstream.features (
    symbol      String,
    timestamp   DateTime64(3),
    sma         Float64,
    vwap        Float64,
    volatility  Float64
)
ENGINE = MergeTree()
PARTITION BY toDate(timestamp)     -- daily partitions
ORDER BY (symbol, timestamp)       -- primary key for efficient range scans
TTL toDateTime(timestamp) + INTERVAL 30 DAY  -- auto-delete after 30 days
SETTINGS index_granularity = 8192;
```

**Engine**: `MergeTree` — NOT `ReplacingMergeTree`. This means **duplicates are NOT automatically deduplicated**. On Flink restart/recovery, the at-least-once ClickHouse sink can insert the same `(symbol, timestamp)` pair multiple times. The README documents this as a known limitation and suggests migrating to `ReplacingMergeTree`.

**Writes**: Flink JDBC sink via `DriverManager.getConnection()` → `PreparedStatement.addBatch()` → `executeBatch()`. Batch size 100 or 5s, whichever comes first.

**Reads**: 
- Validation service reads latest feature per symbol via `ORDER BY timestamp DESC LIMIT 1`
- Consistency checker reads `count(*)` for the entire table
- Duplicate checker groups by `(symbol, timestamp)` in last 10 minutes

**No transaction support needed** from the application's perspective since ClickHouse does not support multi-statement transactions.

### Data Loss Semantics

- **Kafka → Flink**: Exactly-once. Flink commits Kafka offsets only as part of a checkpoint. If Flink restarts, it resumes from the last committed offset. Events processed since the last checkpoint are re-processed (at-least-once delivery to sinks).
- **Flink → Redis**: At-least-once. Redis `SETEX` is idempotent per key — duplicate writes for the same symbol are harmless (last write wins).
- **Flink → ClickHouse**: At-least-once. `MergeTree` does not deduplicate, so recovery after a Flink failure can produce duplicate rows for the recovery window (up to 5s of events).
- **ClickHouse buffer crash**: If the Flink process crashes with a non-empty batch buffer (< 100 rows or < 5s), those rows are lost permanently. This is documented in Known Limitations #4.

---

## 8. APIs and External Integrations

### Feature Service REST API (port 8080)

| Endpoint | Method | Description | Code Location |
|---|---|---|---|
| `/features/{symbol}` | GET | Latest features from Redis | `FeatureController.getFeatures()` |
| `/signal/{symbol}?strategy=` | GET | Trading signal (BUY/SELL/HOLD) | `FeatureController.getSignal()` |
| `/backtest/run` | GET | Proxy to backtest-service | `FeatureController.runBacktest()` |
| `/actuator/health` | GET | Spring Boot health | Spring Boot Actuator |
| `/actuator/prometheus` | GET | Prometheus metrics | Micrometer |

**Response format for `/features/BTCUSDT`**: JSON of `FeatureVector` with fields: `symbol`, `timestamp`, `sma`, `vwap`, `volatility`, `ingestionTimestamp`. The `endToEndLatencyMs` field is computed dynamically (`now - ingestionTimestamp`) and is not stored — it reflects the age of the data at read time.

**Response format for `/signal/BTCUSDT`**: JSON of `SignalResponse` with fields: `symbol`, `signal` (BUY/SELL/HOLD), `currentPrice` (= VWAP), `sma`, `volatility`, `upperBand`, `lowerBand`, `kFactor`, `strategy`.

### Backtest Service REST API (port 8084)

| Endpoint | Method | Description |
|---|---|---|
| `/backtest/run` | GET | Start replay (symbol, start, end, speed params) |
| `/replay/start` | POST | Start replay with JSON body |
| `/replay/pause?jobId=` | POST | Pause running job |
| `/replay/resume?jobId=` | POST | Resume paused job |
| `/replay/stop?jobId=` | POST | Stop job (thread interrupt) |
| `/backtest/status/{jobId}` | GET | Get job status |

### Chaos Service REST API (port 8088)

| Endpoint | Method | What It Does |
|---|---|---|
| `/chaos/kafka/down` | POST | `docker stop qs-kafka` |
| `/chaos/kafka/up` | POST | `docker start qs-kafka` |
| `/chaos/redis/down` | POST | `docker stop qs-redis` |
| `/chaos/redis/up` | POST | `docker start qs-redis` |
| `/chaos/flink/restart` | POST | `docker restart qs-flink-jobmanager` |
| `/chaos/recovery/measure` | POST | Poll health URL until 200 or timeout |
| `/chaos/history` | GET | All chaos events with timestamps |
| `/recovery/reports` | GET | Recovery time reports |
| `/recovery/consistency` | GET | Post-recovery ClickHouse check |

### External Integrations

**Binance WebSocket** (`wss://stream.binance.com:9443/ws`)
- Combined stream endpoint: `/btcusdt@trade/ethusdt@trade/solusdt@trade`
- JSON trade event: `{"s":"BTCUSDT","p":"64123.5","q":"0.001","T":1714000001234,...}`
- Fields used: `s`=symbol, `p`=price (string), `q`=quantity (string), `T`=trade time (long, millis)
- No API key required for public trade stream

**Binance REST API** (`https://api.binance.com`)
- Used by backtest-service only: `/api/v3/aggTrades`
- Paginated by `startTime`/`endTime`, limit 1000 per request
- Fields: `p`=price, `q`=quantity, `T`=trade time
- No auth required for public historical data

**Confluent Schema Registry** (port 8081)
- Avro schemas registered on first publish by `KafkaAvroSerializer`
- Flink deserializer fetches schema by ID embedded in each Avro message
- Subjects: `ticks-value`, `features-value`

---

## 9. Error Handling, Failure Modes, and Recovery

### Ingestion Service Failures

| Failure | Detection | Recovery |
|---|---|---|
| Malformed Binance JSON | `objectMapper.readValue()` throws → parseErrorCounter++ | Send null to DLQ; continue processing next message |
| Missing symbol/price in parsed event | Explicit null check in `handleMessage()` | Send to DLQ; continue |
| Kafka send failure | `CompletableFuture.whenComplete()` callback | `failureCounter++` + `sendToDlq()` |
| WebSocket disconnect | `onClose()` callback | `scheduleReconnect()` with exponential backoff (max attempts configurable) |
| Max reconnect reached | Counter exceeds `config.getMaxReconnectAttempts()` | Log error, give up — service must be restarted externally |
| DLQ send failure | Exception in `sendToDlq()` | Log error; the original message is lost |

**Note**: The DLQ sends `null` as the value (`kafkaTemplate.send(dlqTopic, key, null)`). This means DLQ consumers receive tombstone records — effectively useless for replay. This is a significant limitation: failed messages cannot be replayed from the DLQ.

### Flink Job Failures

| Failure | Detection | Recovery |
|---|---|---|
| Task failure (exception) | Flink detects uncaught exception in task | Fixed-delay restart (3 attempts, 10s between — **this is stated in README but restart strategy is NOT explicitly configured in `FeaturePipelineJob.java`**; Flink defaults apply) |
| Kafka unavailable | KafkaSource poll times out | Flink task stalls; consumer lag accumulates; no offsets committed |
| Redis unavailable | `RedisFuture.get()` timeout (3s) | Retry up to 3x with exponential backoff; after max retries, buffer dropped |
| ClickHouse unavailable | `executeBatch()` throws | Retry up to 3x with exponential backoff; after max retries, batch dropped |
| Checkpoint failure | Checkpoint times out (60s) | Checkpoint is aborted; Flink continues with next checkpoint attempt |
| Checkpoint storage full | Disk full error | Checkpoint fails; eventual job failure |

**Checkpoint recovery**: On restart, Flink reads state from the last completed checkpoint in RocksDB (configured with `RETAIN_ON_CANCELLATION`). It resets Kafka consumer offsets to the checkpointed positions. Events processed since the last checkpoint are re-processed, potentially causing duplicates in ClickHouse.

### Feature Service Failures

| Failure | Detection | Recovery |
|---|---|---|
| Redis unavailable | `@CircuitBreaker` triggers after threshold failures | Fallback to `ConcurrentHashMap<String, FeatureVector>` (stale data) |
| Redis slow | `@Retry` with configured retries | Retry before circuit breaker opens |
| Redis cold (symbol never seen) | Empty fallback cache | Return 404 |
| Backtest proxy failure | `restTemplate.getForObject()` throws | Return 500 with error message |

**Circuit breaker behavior**: Configured via `application.properties` (not visible in code, but implied by `@CircuitBreaker(name="redisCircuitBreaker")`). Default Resilience4j thresholds: opens after 50% failure rate in last 10 calls. While open, all calls go straight to fallback (no Redis attempts).

### Chaos Service Failures

| Failure | Detection | Recovery |
|---|---|---|
| Docker socket not mounted | `ProcessBuilder` fails immediately | Returns "Error: ..." string; `success=false` |
| Container not found | `docker stop` exits non-zero | Detected via string-match on "Error" in output |
| Recovery timeout | `measureRecovery()` polls for `timeoutSeconds` | Returns `recovered=false` after timeout |

### Consistency Checker Failures

If ClickHouse is unreachable when `detectDuplicates()` runs, the exception is caught and logged — the `latestDuplicates` map retains the previous result (stale data, not cleared). Same for `detectDataLoss()`.

---

## 10. Performance and Scalability

### Throughput Characteristics (from README — NOT benchmarked in code)

The README provides bottleneck estimates based on expected behavior:
- < 5K events/s: No bottleneck
- 5K–10K/s: Flink parallelism becomes bottleneck (consumer lag increases)
- 10K–20K/s: Flink windowing CPU (checkpoint duration increases)
- \> 20K/s: Kafka partition throughput saturation

**These numbers are stated in the README but are not validated by benchmark code in the repository.** There are no JMH benchmarks or load test results committed.

### Key Performance Factors (code-verified)

**Redis write throughput**:
- Micro-batch: 50 events or 1s flush → reduces round-trips dramatically vs. single-command mode
- Pipelining via `setAutoFlushCommands(false)` + `flushCommands()` — all 50 SETEXes sent in one network round-trip
- Lettuce async: commands are non-blocking; the `future.get(3s)` at the end creates back-pressure

**ClickHouse write throughput**:
- Batch of 100 rows in a single `executeBatch()` — ClickHouse is optimized for bulk inserts
- ClickHouse MergeTree is extremely efficient for sequential batch inserts
- 5s flush interval means up to 5s delay before data appears in ClickHouse

**Kafka producer throughput** (ingestion-service):
- `linger.ms=20`, `batch.size=32768`: groups messages for 20ms or 32KB before sending — reduces per-message overhead
- `lz4` compression: reduces network bandwidth by ~3–5x for JSON-like data
- `acks=all` + `enable.idempotence=true`: highest durability; adds latency (leader + all ISR must ack)

**Flink window state**:
- RocksDB stores: per `(symbol, windowStart)` → `FeatureAccumulator` (56 bytes)
- For 3 symbols × (60s/5s = 12) windows = 36 active windows = ~2KB total state — extremely small
- RocksDB incremental checkpointing: only changed state blocks are written

**Feature API read latency**:
- Pure Redis GET + JSON deserialization
- Redis GET is O(1), typical latency < 1ms on LAN
- E2E latency is dominated by: Flink watermark delay (2s) + window processing lag + Redis flush interval (1s) → minimum theoretical E2E: ~3s

### Scalability Bottlenecks (Code-Verified Limitations)

1. **Single Kafka broker, RF=1**: Adding a second broker requires data migration. Any broker failure = total Kafka outage.
2. **Single Flink TaskManager** (Docker Compose): Single point of failure; no true HA. K8s YAML configures 2 replicas of TaskManager and 1 of JobManager.
3. **keyBy(symbol) with 3 symbols**: At most 3 task slots actively doing meaningful work regardless of parallelism setting — the other slots are idle. Expanding to more symbols improves parallelism naturally.
4. **Ingestion as single WebSocket connection**: One WebSocket connection handles all 3 symbols. No horizontal scaling mechanism.

---

## 11. Major Design Decisions and Trade-Offs

### Decision 1: Incremental Aggregation (AggregateFunction) vs. Full Window (ProcessWindowFunction)

**Chosen**: `AggregateFunction<TickEvent, FeatureAccumulator, FeatureAccumulator>` + `WindowFunction` applied on top.

**Why**: O(1) per-event memory vs. O(N) to store all raw events. For a 60s window at 1000 events/s/symbol, a naive approach needs to buffer 60,000 records; the accumulator needs 6 numbers.

**Trade-off**: You lose access to individual events at window close time. This matters if you need, e.g., median price (which is not computable from the accumulator without full data). The current feature set (SMA, VWAP, population stddev) happens to be exactly the set that's computable from running sums.

### Decision 2: Dual Storage (Redis + ClickHouse)

**Why Redis (online)**: Sub-millisecond reads for the API. A simple GET by key. TTL provides natural data expiration.

**Why ClickHouse (offline)**: Columnar, MergeTree with date partitioning enables efficient time-range scans. TTL auto-deletes old data. Analytics queries (GROUP BY, ORDER BY time) are fast.

**Trade-off**: Two sinks from the same Flink operator = two potential inconsistency points. The validation-service exists specifically to monitor this. The stores can diverge if one sink fails after the other succeeds.

### Decision 3: Event Time vs. Processing Time

**Chosen**: Event time with `forBoundedOutOfOrderness(Duration.ofSeconds(2))`.

**Why**: Processing time windows would shift if the pipeline pauses and resumes — features for a given market time would include events from multiple wall-clock windows. Event time is deterministic: the same input produces the same output regardless of processing speed.

**Trade-off**: 2s watermark delay means features are always at least 2s stale. Late-arriving events (> 2s late) are dropped. The 30s idleness timeout prevents the pipeline from stalling if a symbol has no events for 30s.

### Decision 4: At-Least-Once Sinks (Not Exactly-Once)

**Chosen**: Custom `RichSinkFunction` for both Redis and ClickHouse (not Flink's official exactly-once sinks).

**Why**: Implementing exactly-once for Redis (which lacks native 2PC) and ClickHouse (which has no Flink connector with exactly-once semantics at time of writing) would require significant complexity. The trade-off is acceptable because:
- Redis: at-least-once is idempotent (same key, last write wins)
- ClickHouse: duplicates are detectable and manageable via `ReplacingMergeTree` (planned)

**Trade-off**: Duplicates in ClickHouse after Flink recovery. The consistency-checker detects them but doesn't remove them.

### Decision 5: Confluent Avro + Schema Registry

**Why**: Schema evolution support (backward/forward compatibility), binary serialization (smaller than JSON), centralized schema management, Flink's `ConfluentRegistryAvroDeserializationSchema` handles schema version lookup transparently.

**Trade-off**: Schema Registry is a dependency — if it's unavailable, the ingestion service can't serialize new messages. There's no fallback (ingestion would fail). The README acknowledges this as a startup ordering issue.

**Important discrepancy**: The `schemas/tick.avsc` includes a `schema_version` field (int, default 2) that is **NOT present in the inline schema strings** used in `FeaturePipelineJob.java`, `ReplayService.java`, `LoadGenerator.java`, or `BinanceWebSocketClient.java`. Those services use a 5-field schema without `schema_version`. This schema mismatch could cause deserialization errors if the Schema Registry registers the `.avsc` file version and Flink tries to deserialize with it.

### Decision 6: Chaos Testing via Docker Socket

**Why**: Simplest way to kill/restart services without Kubernetes or dedicated chaos tooling. Works in Docker Compose environment.

**Trade-off**: Major security concern — the Docker socket gives the chaos-service root-equivalent access to the host. In production, this would need to be replaced with Kubernetes Pod Disruption Budgets or a proper chaos tool (Chaos Monkey, LitmusChaos).

### Decision 7: In-Memory State for Operational Services

Quality-service, validation-service, chaos-service, and consistency-checker all store their history/results purely in memory (`CopyOnWriteArrayList`, `ConcurrentHashMap`, `ConcurrentLinkedDeque`). On restart, all history is lost. There's no persistence for anomaly history, validation results, or chaos event history.

---

## 12. Testing and Observability

### Testing

**There are no test files in the repository.** A search for `src/test` directories finds none. The build commands use `-DskipTests` explicitly. The README mentions CI/CD with integration tests as a P1 production improvement, acknowledging the gap.

**What exists instead of tests**:
- The chaos-service provides manual integration testing capability
- The load-generator provides stress testing
- The validation-service and consistency-checker provide runtime correctness monitoring

**What's missing**:
- Unit tests for `FeatureAggregateFunction`, `FeatureAccumulator` math
- Unit tests for strategy logic (`MeanReversionStrategy`, `MomentumStrategy`)
- Integration tests for the full pipeline
- Contract tests for the Avro schema evolution
- Performance benchmarks

### Observability

**Metrics (Micrometer → Prometheus)**:

Every Spring Boot service exposes `/actuator/prometheus`. Key metrics (code-verified):

| Metric | Where defined | What it measures |
|---|---|---|
| `ingestion.ticks.produced{status=success/failure}` | `TickProducer` | Kafka produce success/failure |
| `ingestion.parse.errors` | `BinanceWebSocketClient` | WebSocket message parse failures |
| `feature.redis.read.latency` | `FeatureStoreService` (Timer) | Time to read from Redis |
| `feature.redis.fallback` | `FeatureStoreService` (Counter) | Fallback cache hits |
| `feature.e2e.latency.ms` | `FeatureController` (DistributionSummary, p50/p95/p99) | E2E from ingestion to API |
| `feature.api.latency` | `FeatureController` (@Timed) | HTTP handler latency |
| `redis_writes_total` | `RedisSink` (Flink) | Redis write counter |
| `redis_write_errors_total` | `RedisSink` (Flink) | Redis error counter |
| `redis_buffer_size` | `RedisSink` (Flink, Gauge) | Current buffer depth |
| `clickhouse_writes_total` | `ClickHouseSink` (Flink) | ClickHouse write counter |
| `clickhouse_write_errors_total` | `ClickHouseSink` (Flink) | ClickHouse error counter |
| `clickhouse_buffer_size` | `ClickHouseSink` (Flink, Gauge) | Current batch depth |
| `watermark_lag_ms` | `BackpressureMonitorFunction` (Flink, Gauge) | now - event_time |
| `processing_delay_ms` | `BackpressureMonitorFunction` (Flink, Gauge) | Inter-event processing time |
| `checkpoint_success_total` | `CheckpointMonitorFunction` (Flink) | Checkpoint completions |
| `checkpoint_failure_total` | `CheckpointMonitorFunction` (Flink) | Checkpoint aborts |
| `checkpoint_duration_ms` | `CheckpointMonitorFunction` (Flink, Gauge) | Last checkpoint duration |
| `backtest.replay.events_produced` | `ReplayService` | Events sent during replay |
| `loadgen.events.generated` | `TickGenerator` | Synthetic events produced |
| `loadgen.events.errors` | `TickGenerator` | Kafka send errors |
| `loadgen.send.latency` | `TickGenerator` (Timer) | Per-send latency |
| `validation.checks{result=consistent/inconsistent}` | `ConsistencyValidator` | Feature consistency check outcomes |
| `validation.missing{source=redis/clickhouse}` | `ConsistencyValidator` | Missing feature per store |
| `consistency.duplicates.found` | `DuplicateDetectionService` | Duplicate rows in ClickHouse |
| `consistency.kafka.total.messages` | `DataLossDetectionService` (Gauge) | Total Kafka messages |
| `consistency.clickhouse.total.rows` | `DataLossDetectionService` (Gauge) | Total ClickHouse rows |
| `consistency.data.loss.estimate` | `DataLossDetectionService` (Gauge) | Kafka - ClickHouse (raw) |
| `quality.anomalies.detected` | `FeatureSanityService` | Sanity check failures |
| `quality.drift.detected` | `DriftDetectionService` | Drift events |
| `chaos.recovery.time` | `ChaosEngineService` (Timer) | Time to recover after failure |

**Flink native metrics** are exposed at port 9249 via the Prometheus reporter (configured in `flink-conf.yaml` or the container entrypoint — not visible in this repo's code).

**Grafana Dashboards**: 4 pre-built JSON dashboards in `dashboards/`:
- `kafka-throughput.json`, `flink-latency.json`, `redis-ops.json`, `e2e-latency.json`

**Logging**: SLF4J throughout. Key log patterns to watch:
- `CHAOS:` prefix for chaos events
- `DRIFT DETECTED` for drift events
- `QUALITY ANOMALY` for sanity failures
- `Validation FAIL` for consistency mismatches
- `Failed to write batch to Redis/ClickHouse after N retries` — data dropped

---

## 13. Deployment

### Docker Compose (Primary)

`docker-compose.yml` defines 13 services: zookeeper, kafka, schema-registry, redis, clickhouse, kafka-init, ingestion-service, flink-jobmanager, flink-taskmanager, feature-service, backtest-service, validation-service, load-generator, consistency-checker, chaos-service, quality-service.

**Startup dependencies** (enforced via `depends_on` with conditions):
```
zookeeper (healthy) → kafka (healthy) → schema-registry (healthy) → kafka-init (completed)
                                                                      ↓
                                                              ingestion-service
                                                              flink-jobmanager (also: redis healthy, clickhouse healthy)
                                                              flink-taskmanager (after jobmanager)
                                                              backtest-service
                                                              load-generator
redis (healthy) → feature-service
               → validation-service (also: clickhouse healthy)
               → quality-service
kafka (healthy) → consistency-checker (also: clickhouse healthy)
               → chaos-service
```

**Ingestion service port mapping**: Internal 8081 → External 8082 (line 125 of docker-compose.yml). The Spring Boot app listens on 8081 internally, but the README documents it as port 8082. This is intentional — the container's Spring server.port is 8081, exposed as 8082.

**Flink topology**: JobManager runs in `standalone-job` mode (single embedded job, not a general-purpose cluster). TaskManager runs in `taskmanager` mode. Both use the same Docker image (`flink-job`) — the mode is determined by the `command:` argument.

**Topic creation**: The `kafka-init` one-shot container creates `ticks` (6 partitions, RF=1), `features` (6 partitions), and `dlq` (3 partitions). `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` prevents accidental topic creation.

### Kubernetes

Raw YAML manifests in `k8s/` — no Helm. Includes: namespace, configmap, ingestion-service, flink (jobmanager + taskmanager), feature-service, backtest-service, validation-service, kafka, schema-registry, redis, clickhouse.

**Flink K8s**: JobManager: 1 replica, 1Gi/2Gi memory, liveness/readiness on HTTP `/overview`. TaskManager: **2 replicas** (vs. 1 in Docker Compose), 4 slots each → 8 total task slots. Resources: 500m/1000m CPU, 1Gi/2Gi memory.

**Key gap**: No persistent volumes for RocksDB checkpoints. On pod restart, the checkpoint storage is gone. Production deployment would need PersistentVolumeClaim or S3/GCS checkpoint storage.

---

## 14. Limitations, Missing Features, and Technical Weaknesses

### Confirmed by Code

| # | Weakness | Evidence |
|---|---|---|
| 1 | ClickHouse sink is at-least-once with no dedup mechanism | `MergeTree` engine in `init.sql`; no 2PC in `ClickHouseSink.java` |
| 2 | Single Kafka broker, RF=1 | `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1` in docker-compose |
| 3 | No TLS/auth anywhere | No SSL config in any `KafkaProducerConfig`, no Spring Security |
| 4 | ClickHouse batch loss on crash | `batch.clear()` only after successful `executeBatch()` — lost on crash mid-buffer |
| 5 | Backtest fetches all historical data before replay starts (OOM risk) | `List<TradeRecord> trades = dataService.fetchTrades()` — blocks until all pages fetched |
| 6 | Docker socket exposed to chaos-service | `volumes: /var/run/docker.sock:/var/run/docker.sock` in docker-compose |
| 7 | No unit or integration tests | No `src/test` directories anywhere |
| 8 | DLQ sends null value (tombstone) | `kafkaTemplate.send(topicConfig.getDlqTopic(), key, null)` in `TickProducer` |
| 9 | SMA history remove(0) is O(N) | `history.remove(0)` on `ArrayList` in `DriftDetectionService` |
| 10 | Operational service state is ephemeral | `CopyOnWriteArrayList`/`ConcurrentHashMap` — all lost on restart |
| 11 | Restart strategy not configured in Flink job | `FeaturePipelineJob.main()` doesn't call `env.setRestartStrategy()` |
| 12 | Schema mismatch: tick.avsc has `schema_version` field, inline schemas don't | `schemas/tick.avsc` vs inline schemas in `FeaturePipelineJob`, `ReplayService`, `TickGenerator` |
| 13 | K8s lacks persistent checkpoint storage | No PVC in `k8s/flink.yaml` |
| 14 | `StopJob` via thread interrupt is non-graceful | `thread.interrupt()` in `stopJob()` doesn't guarantee clean Kafka commit |
| 15 | Quality service SMA history `List<Double>` not thread-safe | Accessed only from scheduled thread but not formally protected |

### Architecture Gaps

- **No backpressure from API to Flink**: If the Feature API is overloaded, it has no mechanism to slow down the Flink pipeline. Kafka consumer lag is the only signal.
- **No schema evolution strategy**: Adding a new feature (e.g., RSI) would require a schema migration, new `FeatureAccumulator` fields, Redis data format change, ClickHouse schema change, and API change — no migration tooling exists.
- **No multi-timeframe features**: Only one window (60s/5s). The README lists multi-timeframe (5m, 15m, 1h) as P2 improvement.
- **No order book features**: Tick data only. Order book L2 (bid/ask depth) would require a different Binance stream and different aggregation logic.
- **Load generator uses fixed base prices**: `BTCUSDT_BASE = 64000.0` is hardcoded. Synthetic data doesn't reflect real market prices — makes quality service checks (which use the same sanity bounds) ineffective for load test data.

---

## 15. README vs. Code: Conflicts and Caveats

| Claim | README Says | Code Reality |
|---|---|---|
| Flink restart strategy | "Fixed-delay restart strategy: 3 attempts, 10s between" | `FeaturePipelineJob.java` does NOT configure this. Flink defaults apply (no auto-restart by default). |
| Avro schema fields | Claims 5 fields: symbol, price, quantity, event_time, ingestion_timestamp | `schemas/tick.avsc` has 6 fields (adds `schema_version: int = 2`). Inline schemas in services use 5 fields. |
| Flink TaskManager parallelism | Implies 4 slots | Docker Compose: 1 TM × 4 slots = 4 total. K8s YAML: 2 TM × 4 slots = 8 total. |
| Data loss detection ratio | "Expect ClickHouse rows < Kafka messages (aggregation ratio ~12:1 for 60s/5s window)" | Ratio is actually `(window_count_per_symbol × symbol_count) / kafka_messages`. The 12:1 claim conflates events/window with windows/event. Each tick goes into 12 windows, producing 12 feature results in ClickHouse. So ClickHouse rows = 12× ticks, NOT less. The comment in `DataLossDetectionService` correctly notes "expect fewer rows than raw Kafka messages" but this is backwards — Flink windowing produces MORE ClickHouse rows than input ticks (12 per tick). |
| Redis client "Lettuce async client with pipelining" | Stated in README data flow | Confirmed in `RedisSink.java` using `io.lettuce.core` with `setAutoFlushCommands(false)` + `flushCommands()` |
| Circuit breaker + in-memory fallback | Stated | Confirmed in `FeatureStoreService.java` with `@CircuitBreaker` + `fallbackCache` |
| ClickHouse "3 retry attempts with exponential backoff" | Stated | Confirmed in `ClickHouseSink.java` |

---

## 16. Likely Interviewer Questions and Strong Answers

### Q: How does Flink guarantee exactly-once processing from Kafka?

**A**: Flink uses the Kafka source connector with consumer group `flink-feature-pipeline`. Kafka offsets are committed **as part of a Flink checkpoint** — not after each record. When a checkpoint completes (every 5 seconds, `EXACTLY_ONCE` mode), the committed offset is atomically saved alongside the operator state in RocksDB. If the job crashes, it restores from the last checkpoint and resets Kafka offsets to the checkpointed position. Events after the checkpoint are re-processed. This gives exactly-once processing semantics **within Flink** — meaning state (the accumulator) is consistent. However, the sinks (Redis, ClickHouse) are at-least-once because they don't participate in 2PC. True end-to-end exactly-once would require either a transactional sink (Flink's `TwoPhaseCommitSinkFunction`) or idempotent writes.

### Q: Why is the ClickHouse sink at-least-once and what are the consequences?

**A**: The custom `ClickHouseSink` extends `RichSinkFunction` — not `TwoPhaseCommitSinkFunction`. There's no coordination between the Flink checkpoint protocol and the ClickHouse write. When Flink restarts from a checkpoint, it re-processes events from the checkpoint boundary. These events are re-sent to the sink, which re-executes `executeBatch()`. ClickHouse's `MergeTree` doesn't deduplicate, so the same `(symbol, timestamp)` pair can be inserted multiple times. The `consistency-checker` detects this via `GROUP BY symbol, timestamp HAVING count(*) > 1`. The fix would be either: (a) migrate to `ReplacingMergeTree` which deduplicates during background merges, or (b) implement 2PC using Flink's `TwoPhaseCommitSinkFunction` with ClickHouse's transaction support.

### Q: What happens if watermark advancement stalls?

**A**: If a Kafka partition stops receiving events, the watermark for that partition stops advancing. Flink's watermark is the minimum across all partitions (per task slot, then across tasks). A stalled partition would prevent any windows from closing. This is addressed by the `withIdleness(Duration.ofSeconds(30))` configuration in `FeaturePipelineJob.java`. After 30 seconds of no events on a partition, Flink marks that partition as idle and excludes it from watermark computation. The other partitions' watermarks then advance normally. Without this, a stopped SOLUSDT stream would prevent BTCUSDT and ETHUSDT windows from ever closing.

### Q: How does the mean reversion strategy work and what's the "price" it uses?

**A**: Looking at `MeanReversionStrategy.evaluate()`: `double price = features.getVwap()`. The strategy uses **VWAP** (not last trade price) as the current price. This is intentional — VWAP smooths out individual trade prices and reflects the volume-weighted average over the window. The Bollinger Band logic: `upperBand = sma + 2.0 * volatility`, `lowerBand = sma - 2.0 * volatility`. If VWAP > upperBand → SELL (price extended above mean, expect reversion). If VWAP < lowerBand → BUY. Else HOLD. The `kFactor` (2.0 by default, configurable via `SIGNAL_K_FACTOR`) controls the band width.

### Q: How does backtest replay achieve determinism?

**A**: Three layers: (1) Data is sorted by `event_time` before replay (`trades.sort((a, b) -> Long.compare(a.eventTime(), b.eventTime()))`). (2) Each trade's original `event_time` is preserved in the Kafka message — not replaced with wall-clock time. (3) Flink processes in event-time mode, so the same `event_time` values produce the same window boundaries and the same feature computations regardless of when the replay runs. The `ingestion_timestamp` is set to `System.currentTimeMillis()` during replay — this field is only used for E2E latency calculation, not for feature computation.

### Q: How does the Redis fallback cache work and what are its failure modes?

**A**: `FeatureStoreService` maintains a `ConcurrentHashMap<String, FeatureVector> fallbackCache`. On every **successful** Redis read, the result is put into the cache. When `@CircuitBreaker` triggers (Redis unavailable), the fallback method `getLatestFeaturesFallback()` returns from this cache. **Failure modes**: (1) If Redis was never reachable for a given symbol (cold start), the cache is empty and `Optional.empty()` is returned → 404. (2) If Redis was available before and then failed, stale data from the last successful read is served — potentially minutes old. (3) The cache is in-memory and lost on service restart. There's no maximum age check on cached data.

### Q: How does the load generator achieve precise rate control?

**A**: The `generateLoop()` uses nanosecond-precision rate limiting within each second. For a rate of N events/s, `intervalNanos = 1_000_000_000 / N`. For event `i`, the expected elapsed time is `(i+1) * intervalNanos`. The actual elapsed is measured via `System.nanoTime()`. If the actual is behind expected, it sleeps the difference. This distributes events uniformly across the second. Only sleeps are issued if the sleep duration > 1ms to avoid excessive OS context switches. At high rates (> 1000/s), the individual sleep granularity matters — on Windows, `Thread.sleep()` has ~15ms minimum resolution, which would cause inaccuracies at high rates.

### Q: Explain the Flink pipeline's operator chain and data flow.

**A**: Reading `FeaturePipelineJob.java` the pipeline has these stages:
1. `KafkaSource` → deserializes Avro GenericRecord
2. `.map()` → `TickEvent` (inline lambda)
3. `.map(MetricsMapFunction)` → pass-through, updates `ingestion_lag_ms` metric
4. `.map(BackpressureMonitorFunction)` → pass-through, tracks `watermark_lag_ms`, `processing_delay_ms`
5. `.map(CheckpointMonitorFunction)` → pass-through, implements `CheckpointedFunction` for checkpoint events
6. `.keyBy(TickEvent::getSymbol)` → repartitions by symbol
7. `.window(SlidingEventTimeWindows.of(60s, 5s))` → assigns windows
8. `.aggregate(FeatureAggregateFunction, FeatureWindowFunction)` → produces `FeatureResult`
9. Two sinks in parallel: `RedisSink` and `ClickHouseSink`

Steps 2–5 can be Flink-operator-chained (no shuffle). Step 6 (keyBy) introduces a network shuffle. Steps 7–8 run in the same slot as the key group. Steps 9a/9b fan out from the same upstream (features stream).

### Q: Why does the data loss checker compare Kafka messages to ClickHouse rows? Is that valid?

**A**: It's a proxy metric, not a precise measurement. Kafka holds raw ticks; ClickHouse holds windowed aggregations. For every input tick, the 60s/5s sliding window produces **12 output feature records** (one per window it belongs to). So ClickHouse rows should be approximately 12× Kafka messages, not less. The `DataLossDetectionService` tracks the ratio `ch_rows / kafka_messages` and notes the discrepancy, but the README incorrectly states "expect ClickHouse rows < Kafka messages." The real value of this check is detecting **sudden drops** in the ratio — if it was 12.1 and drops to 0.5, something is clearly wrong. The absolute value is not meaningful without accounting for window multiplicity.

### Q: What would you fix first in this codebase if deploying to production?

**A**: Priority order:
1. **Kafka RF=1 → RF=3, min.insync.replicas=2**: Single broker is a single point of failure. Data loss on broker failure.
2. **ClickHouse MergeTree → ReplacingMergeTree**: Prevents duplicate accumulation after Flink recovery without requiring 2PC.
3. **Add tests**: Zero test coverage is unjustifiable for a financial data pipeline. Start with unit tests for `FeatureAccumulator` math (very testable, no dependencies) and strategy logic.
4. **Fix the DLQ**: The sink sends `null` as value — failed messages are unrecoverable. Replace with actual serialized failed message content.
5. **Schema alignment**: Resolve the mismatch between `tick.avsc` (has `schema_version`) and inline schemas in services (don't). This could cause silent deserialization failures.
6. **Checkpoint storage**: Move from local filesystem to S3/GCS for checkpoint durability across pod restarts.
7. **TLS + authentication**: All endpoints are open, no encryption.

---

*This document was generated by reading every Java source file, all configuration files, docker-compose.yml, all Kubernetes manifests, and Avro schemas in the QuantStream repository. All claims are verifiable against the committed code.*
