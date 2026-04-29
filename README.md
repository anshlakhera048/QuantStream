# QuantStream — Production Runbook

Real-time financial feature engineering pipeline. Ingests trade data from Binance via WebSocket, computes rolling SMA/VWAP/Volatility over sliding windows in Apache Flink, stores results in Redis (online) and ClickHouse (offline), and exposes features + trading signals through a REST API. Includes deterministic replay, load generation, chaos testing, data quality monitoring, and consistency validation across stores.

---

## Table of Contents

1. [Architecture](#architecture)
2. [Tech Stack](#tech-stack)
3. [Data Flow](#data-flow)
4. [Prerequisites](#prerequisites)
5. [Setup Instructions](#setup-instructions)
6. [Verify System](#verify-system)
7. [Replay / Backtesting](#replay--backtesting)
8. [Load Testing](#load-testing)
9. [Failure Testing (Chaos)](#failure-testing-chaos)
10. [Validation](#validation)
11. [Metrics & Observability](#metrics--observability)
12. [Troubleshooting](#troubleshooting)
13. [Known Limitations](#known-limitations)
14. [Production Improvements](#production-improvements)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                                                                                 │
│   ┌───────────┐     ┌──────────────┐     ┌─────────┐     ┌────────────────┐     ┌───────────┐ │
│   │ Binance   │────▶│  Ingestion   │────▶│  Kafka  │────▶│   Flink Job    │────▶│   Redis   │ │
│   │ WebSocket │     │  Service     │     │ (ticks) │     │ (sliding window │     │  (online) │ │
│   └───────────┘     │  :8082       │     │  :9092  │     │  aggregation)  │     │  :6379    │ │
│                     └──────────────┘     └─────────┘     └────────┬───────┘     └─────┬─────┘ │
│                            ▲                  ▲                    │                   │       │
│   ┌───────────┐            │                  │                   ▼                   ▼       │
│   │ Backtest  │────────────┘                  │            ┌────────────┐      ┌────────────┐ │
│   │ Service   │  (replay)                     │            │ ClickHouse │      │Feature API │ │
│   │ :8084     │                               │            │ (offline)  │      │   :8080    │ │
│   └───────────┘                               │            │  :8123     │      └────────────┘ │
│                                               │            └────────────┘                     │
│   ┌───────────┐                               │                                              │
│   │   Load    │───────────────────────────────┘                                              │
│   │ Generator │  (synthetic ticks)                                                           │
│   │ :8086     │                                                                              │
│   └───────────┘                                                                              │
│                                                                                               │
│   ┌────────────────────────── Operational Services ──────────────────────────────┐            │
│   │  Validation :8085 │ Consistency-Checker :8087 │ Chaos :8088 │ Quality :8089  │            │
│   └──────────────────────────────────────────────────────────────────────────────┘            │
│                                                                                               │
│   Schema Registry :8081                                                                       │
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## Tech Stack

| Layer | Technology | Version |
|-------|-----------|---------|
| Language | Java | 17 |
| Stream Processing | Apache Flink (DataStream API) | 1.18.1 |
| Messaging | Apache Kafka (Confluent) | 7.6.0 |
| Serialization | Apache Avro + Confluent Schema Registry | 1.11.3 |
| Online Store | Redis (Lettuce async client) | 7 |
| Offline Store | ClickHouse (MergeTree engine) | 24.1 |
| API Framework | Spring Boot | 3.2.5 |
| Resilience | Resilience4j (circuit breaker + retry) | 2.2.0 |
| State Backend | RocksDB (incremental checkpoints) | — |
| Containers | Docker + Docker Compose | 3.8 |
| Orchestration | Kubernetes (raw YAMLs with probes) | — |
| Dashboards | Grafana (JSON provisioning) | — |

---

## Data Flow

```
1. Binance WebSocket → Ingestion Service
   - Connects to wss://stream.binance.com:9443/ws
   - Symbols: BTCUSDT, ETHUSDT, SOLUSDT (configurable)
   - Parses JSON trade events → Avro GenericRecord

2. Ingestion → Kafka
   - Topic: "ticks" (6 partitions)
   - Key: symbol (ensures per-symbol ordering within partition)
   - Idempotent producer: acks=all, enable.idempotence=true, lz4 compression
   - Failed messages → "dlq" topic (3 partitions)

3. Kafka → Flink
   - Consumer group: "flink-feature-pipeline"
   - Event-time watermarks: 2s bounded out-of-orderness, 30s idleness
   - Checkpointing: 5000ms, EXACTLY_ONCE, RocksDB state backend

4. Flink Processing
   - Key by symbol
   - Sliding window: 60s size, 5s slide
   - Incremental aggregation (O(1) per event):
     • SMA = Σ(price) / count
     • VWAP = Σ(price × quantity) / Σ(quantity)
     • Volatility = √(Σ(price²)/n − mean²)

5. Flink → Redis (online store)
   - Lettuce async client with pipelining
   - Micro-batch: 50 events OR 1s flush interval
   - Key: "feature:{SYMBOL}", TTL: 300s

6. Flink → ClickHouse (offline store)
   - JDBC batch insert: 100 rows OR 5s flush interval
   - Table: quantstream.features (MergeTree, partitioned by date)
   - 3 retry attempts with exponential backoff

7. Feature API ← Redis
   - GET /features/{symbol} reads from Redis
   - Circuit breaker + in-memory fallback cache on Redis failure
   - Computes trading signals (mean reversion / momentum)
```

---

## Prerequisites

### Required

| Tool | Version | Purpose |
|------|---------|---------|
| Java JDK | 17+ | Compile and run services |
| Apache Maven | 3.8+ | Build Java projects |
| Docker Desktop | 4.x+ | Run containerized infrastructure |
| Docker Compose | v2+ | Orchestrate multi-container setup |

### If Docker is unavailable

If Docker Desktop cannot run (e.g., WSL2/Hyper-V disabled), you have these fallback options:

**Option A: Run infrastructure externally, services locally**

Install and start these individually:
```bash
# Kafka + Zookeeper (download from https://kafka.apache.org/downloads)
bin/zookeeper-server-start.sh config/zookeeper.properties
bin/kafka-server-start.sh config/server.properties

# Redis (https://redis.io/download or Windows: https://github.com/tporadowski/redis)
redis-server

# ClickHouse (https://clickhouse.com/docs/en/install)
clickhouse-server --config-file=/etc/clickhouse-server/config.xml

# Schema Registry (https://docs.confluent.io/platform/current/schema-registry/)
schema-registry-start etc/schema-registry/schema-registry.properties
```

Then run Java services directly:
```bash
cd ingestion-service && mvn spring-boot:run
cd flink-job && mvn exec:java -Dexec.mainClass="com.quantstream.flink.FeaturePipelineJob"
cd feature-service && mvn spring-boot:run
```

**Option B: Remote infrastructure**

Set environment variables pointing to remote services:
```bash
export KAFKA_BOOTSTRAP_SERVERS=your-kafka-host:9092
export SCHEMA_REGISTRY_URL=http://your-sr-host:8081
export REDIS_HOST=your-redis-host
export CLICKHOUSE_URL=jdbc:clickhouse://your-ch-host:8123/quantstream
```

**Option C: Use Podman as Docker alternative**

```bash
podman-compose up --build
```

---

## Setup Instructions

### Step 1: Clone and build all services

```bash
cd ingestion-service && mvn clean package -DskipTests && cd ..
cd flink-job && mvn clean package -DskipTests && cd ..
cd feature-service && mvn clean package -DskipTests && cd ..
cd backtest-service && mvn clean package -DskipTests && cd ..
cd validation-service && mvn clean package -DskipTests && cd ..
cd load-generator && mvn clean package -DskipTests && cd ..
cd validation/consistency-checker && mvn clean package -DskipTests && cd ../..
cd chaos-service && mvn clean package -DskipTests && cd ..
cd quality-service && mvn clean package -DskipTests && cd ..
```

### Step 2: Start infrastructure + all services

```bash
docker-compose up --build -d
```

### Step 3: Wait for healthy services

```bash
# Watch container health (wait until all show "healthy" or "Up")
docker-compose ps

# Specifically wait for Kafka (required by all app services)
docker exec qs-kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Expected topics after startup:
```
ticks
features
dlq
```

### Step 4: Verify data is flowing

```bash
# Check ingestion is producing
docker logs qs-ingestion --tail 5

# Check Flink is processing
curl -s http://localhost:8083/jobs/overview | python -m json.tool
```

---

## Verify System

### Kafka — confirm ticks are flowing

```bash
# Consume 5 messages from ticks topic
docker exec -it qs-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic ticks \
  --from-beginning \
  --max-messages 5

# Check topic offsets (total messages)
docker exec qs-kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic ticks
```

### Redis — confirm features are written

```bash
# Check if feature key exists for BTCUSDT
docker exec qs-redis redis-cli GET "feature:BTCUSDT"

# Check all feature keys
docker exec qs-redis redis-cli KEYS "feature:*"

# Check TTL
docker exec qs-redis redis-cli TTL "feature:BTCUSDT"
```

### ClickHouse — confirm rows are persisted

```bash
# Query latest features
docker exec qs-clickhouse clickhouse-client \
  --query "SELECT symbol, timestamp, sma, vwap, volatility FROM quantstream.features ORDER BY timestamp DESC LIMIT 10"

# Count total rows
docker exec qs-clickhouse clickhouse-client \
  --query "SELECT count() FROM quantstream.features"

# Count per symbol
docker exec qs-clickhouse clickhouse-client \
  --query "SELECT symbol, count() as cnt FROM quantstream.features GROUP BY symbol"
```

### Feature API — confirm end-to-end

```bash
# Get latest features
curl -s http://localhost:8080/features/BTCUSDT | python -m json.tool

# Get trading signal
curl -s http://localhost:8080/signal/BTCUSDT | python -m json.tool

# Health check
curl -s http://localhost:8080/actuator/health
```

### Flink — confirm job is running

```bash
# Job overview (should show RUNNING state)
curl -s http://localhost:8083/jobs/overview | python -m json.tool

# Check exceptions (should be empty)
curl -s http://localhost:8083/jobs/$(curl -s http://localhost:8083/jobs/overview | python -c "import sys,json; print(json.load(sys.stdin)['jobs'][0]['jid'])")/exceptions
```

### Schema Registry — confirm schemas registered

```bash
# List all subjects
curl -s http://localhost:8081/subjects

# Check ticks schema
curl -s http://localhost:8081/subjects/ticks-value/versions/latest | python -m json.tool
```

---

## Replay / Backtesting

The backtest-service replays historical Binance data through the same Kafka → Flink pipeline using a controllable virtual clock.

### Replay Modes

| Mode | Behavior | Use Case |
|------|----------|----------|
| `REALTIME` | Original inter-event timing (1:1 speed) | Simulating live market |
| `ACCELERATED` | Scaled delays (e.g., 10× speed) | Fast backtesting |
| `MAX_THROUGHPUT` | No delays, max emission rate | Stress testing pipeline |

### Start a replay

```bash
# Simple GET-based trigger
curl "http://localhost:8084/backtest/run?symbol=BTCUSDT&start=1714000000000&end=1714100000000&speed=10&mode=ACCELERATED"

# Full POST with body
curl -X POST http://localhost:8084/replay/start \
  -H "Content-Type: application/json" \
  -d '{
    "symbol": "BTCUSDT",
    "startTime": 1714000000000,
    "endTime": 1714100000000,
    "speed": 10,
    "mode": "MAX_THROUGHPUT"
  }'
```

### Control a running replay

```bash
# Pause
curl -X POST "http://localhost:8084/replay/pause?jobId=<jobId>"

# Resume
curl -X POST "http://localhost:8084/replay/resume?jobId=<jobId>"

# Stop
curl -X POST "http://localhost:8084/replay/stop?jobId=<jobId>"

# Check status
curl -s "http://localhost:8084/backtest/status/<jobId>"
```

### Determinism guarantees

- Events sorted by `event_time` before replay
- Flink processes in event-time → same windows fire at same timestamps
- Window aggregation is commutative + associative → partition-order independent
- Same input range produces identical features regardless of wall-clock timing

---

## Load Testing

The load-generator produces synthetic ticks at configurable rates for pipeline stress testing.

### Start load generation

```bash
# Start at default rate (1000 events/sec)
curl -X POST http://localhost:8086/loadgen/start

# Check status
curl -s http://localhost:8086/loadgen/status | python -m json.tool
```

### Change rate dynamically

```bash
# Increase to 5000/s
curl -X POST "http://localhost:8086/loadgen/config?rate=5000"

# Enable burst mode (10× spikes for 5s every 30s)
curl -X POST "http://localhost:8086/loadgen/config?rate=5000&burst=true"

# Ramp to 10000/s
curl -X POST "http://localhost:8086/loadgen/config?rate=10000"

# Ramp to 50000/s (stress)
curl -X POST "http://localhost:8086/loadgen/config?rate=50000"
```

### Stop load generation

```bash
curl -X POST http://localhost:8086/loadgen/stop
```

### Ramp strategy for finding max throughput

```bash
# 1. Start at baseline
curl -X POST http://localhost:8086/loadgen/start
curl -X POST "http://localhost:8086/loadgen/config?rate=1000"
sleep 30

# 2. Increase to 5K
curl -X POST "http://localhost:8086/loadgen/config?rate=5000"
sleep 30

# 3. Increase to 10K
curl -X POST "http://localhost:8086/loadgen/config?rate=10000"
sleep 30

# 4. Increase to 20K
curl -X POST "http://localhost:8086/loadgen/config?rate=20000"
sleep 30

# 5. Check for backpressure / lag at each step:
docker exec qs-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group flink-feature-pipeline
```

### Expected bottlenecks

| Rate | Likely Bottleneck | Indicator |
|------|-------------------|-----------|
| <5K/s | None | All healthy |
| 5K–10K/s | Flink parallelism | Consumer lag increasing |
| 10K–20K/s | Flink windowing CPU | Checkpoint duration increasing |
| >20K/s | Network / disk I/O | Kafka partition throughput saturated |

### Stress test script

```bash
./scripts/stress-test.sh 5000 60 false
# Arguments: rate, duration_seconds, burst_enabled
```

---

## Failure Testing (Chaos)

The chaos-service (port 8088) injects infrastructure failures and measures recovery.

### Kafka failure

```bash
# 1. Stop Kafka
curl -X POST http://localhost:8088/chaos/kafka/down

# 2. Wait 30 seconds (pipeline should buffer/pause)
sleep 30

# 3. Restart Kafka
curl -X POST http://localhost:8088/chaos/kafka/up

# 4. Measure recovery
curl -X POST "http://localhost:8088/chaos/recovery/measure?service=kafka&healthUrl=http://qs-kafka:9092&timeoutSeconds=60"

# 5. Check for data loss after recovery
curl -s http://localhost:8087/validation/loss | python -m json.tool
```

**Expected behavior:**
- Flink pauses consuming (no data loss — offsets not committed for unprocessed events)
- After Kafka returns, Flink resumes from last committed offset
- Recovery time: 10–30 seconds
- Data loss: 0 (exactly-once from Kafka → Flink)

### Redis failure

```bash
# 1. Stop Redis
curl -X POST http://localhost:8088/chaos/redis/down

# 2. Test feature API (should use fallback cache)
curl -s http://localhost:8080/features/BTCUSDT | python -m json.tool

# 3. Check circuit breaker state
curl -s http://localhost:8080/actuator/prometheus | grep resilience4j

# 4. Restart Redis
curl -X POST http://localhost:8088/chaos/redis/up

# 5. Verify API serves fresh data again
sleep 10
curl -s http://localhost:8080/features/BTCUSDT | python -m json.tool
```

**Expected behavior:**
- Feature API returns stale cached data (circuit breaker opens)
- Flink Redis sink retries and buffers
- After Redis returns, writes resume; API serves fresh data
- Recovery time: <15 seconds

### Flink restart

```bash
# 1. Restart Flink JobManager
curl -X POST http://localhost:8088/chaos/flink/restart

# 2. Wait for recovery
sleep 30

# 3. Verify job is running again
curl -s http://localhost:8083/jobs/overview | python -m json.tool

# 4. Verify no data loss (checkpoint recovery)
curl -s http://localhost:8087/validation/loss | python -m json.tool

# 5. Check for duplicates (at-least-once sinks may duplicate on recovery)
curl -s http://localhost:8087/validation/duplicates | python -m json.tool
```

**Expected behavior:**
- Flink recovers from last checkpoint (configured: every 5s)
- Fixed-delay restart strategy: 3 attempts, 10s between attempts
- At most 5 seconds of data re-processed (at-least-once to sinks)
- ClickHouse may have duplicates for the recovery window

### View chaos history

```bash
# All chaos events with timestamps and duration
curl -s http://localhost:8088/chaos/history | python -m json.tool

# Recovery reports
curl -s http://localhost:8088/recovery/reports | python -m json.tool

# Post-recovery consistency check
curl -s http://localhost:8088/recovery/consistency | python -m json.tool
```

---

## Validation

### Duplicate detection

```bash
# Check for duplicate (symbol, timestamp) pairs in ClickHouse
curl -s http://localhost:8087/validation/duplicates | python -m json.tool
```

Returns duplicate groups from the last 10 minutes with counts.

### Data loss detection

```bash
# Compare Kafka total offsets vs ClickHouse row count
curl -s http://localhost:8087/validation/loss | python -m json.tool
```

Returns: `kafkaMessages`, `clickhouseRows`, `difference`, `ratio`.

> Note: Kafka has raw ticks; ClickHouse has windowed features. Expect ClickHouse rows < Kafka messages (aggregation ratio ~12:1 for 60s/5s window).

### Online vs. Offline consistency

```bash
# Compare Redis (online) vs ClickHouse (offline) features
curl -s http://localhost:8085/validation/results | python -m json.tool

# Trigger manual check
curl -s http://localhost:8085/validation/trigger
```

### Data quality checks

```bash
# All anomalies (sanity failures + drift alerts)
curl -s http://localhost:8089/quality/anomalies | python -m json.tool

# Feature sanity only (NaN, out-of-range, negative volatility)
curl -s http://localhost:8089/quality/sanity | python -m json.tool

# Drift events only (SMA deviating from rolling baseline)
curl -s http://localhost:8089/quality/drift | python -m json.tool
```

---

## Metrics & Observability

### Prometheus endpoints

Every service exposes metrics at `/actuator/prometheus`:

| Service | Endpoint | Key Metrics |
|---------|----------|-------------|
| Ingestion | http://localhost:8082/actuator/prometheus | `ingestion_ticks_produced_total`, `ingestion_parse_errors_total` |
| Feature API | http://localhost:8080/actuator/prometheus | `feature_e2e_latency_ms`, `feature_redis_read_latency`, `feature_redis_fallback_total` |
| Load Generator | http://localhost:8086/actuator/prometheus | `loadgen_events_generated_total`, `loadgen_send_latency` |
| Validation | http://localhost:8085/actuator/prometheus | `validation_checks_total{result=consistent\|inconsistent}` |
| Consistency | http://localhost:8087/actuator/prometheus | `consistency_duplicates_found_total`, `consistency_data_loss_estimate` |
| Quality | http://localhost:8089/actuator/prometheus | `quality_anomalies_detected_total` |
| Chaos | http://localhost:8088/actuator/prometheus | `chaos_recovery_time_seconds` |
| Flink | http://localhost:9249 | `flink_*` (via Prometheus reporter) |

### Key metrics to monitor

| Metric | What It Tells You | Alert Threshold |
|--------|-------------------|-----------------|
| `feature_e2e_latency_ms{quantile="0.99"}` | End-to-end pipeline latency | > 10s |
| `consistency_data_loss_estimate` | Gap between Kafka and ClickHouse | Sudden increase |
| `consistency_duplicates_found_total` | Rate of ClickHouse duplicates | > 0 after steady state |
| `quality_anomalies_detected_total` | Data quality issues | Any increment |
| `feature_redis_fallback_total` | Redis unavailability events | > 0 |
| Consumer group lag | Flink falling behind Kafka | Lag increasing over time |

### Check consumer lag

```bash
docker exec qs-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group flink-feature-pipeline
```

### View E2E latency

```bash
# From Prometheus (p50, p95, p99)
curl -s http://localhost:8080/actuator/prometheus | grep "feature_e2e_latency"

# From feature response directly
curl -s http://localhost:8080/features/BTCUSDT | python -m json.tool
# Look for "endToEndLatencyMs" field
```

### Grafana dashboards

Pre-built dashboards in `dashboards/` directory:

| File | Content |
|------|---------|
| `kafka-throughput.json` | Producer rate, consumer lag, bytes in/out |
| `flink-latency.json` | Processing latency, checkpoint duration, watermark lag |
| `redis-ops.json` | Write rate, errors, buffer size, circuit breaker state |
| `e2e-latency.json` | Full latency breakdown: ingestion → processing → sink → API |

### Generate full system report

```bash
./scripts/system-report.sh
```

Outputs: throughput, latency, duplicates, data loss, recovery times, quality anomalies in a single report file.

---

## Troubleshooting

### Docker Desktop not starting

**Symptom:** `failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine`

**Causes and fixes:**

1. **WSL2 not enabled:**
   ```powershell
   # Enable WSL feature (requires admin + reboot)
   dism.exe /online /enable-feature /featurename:Microsoft-Windows-Subsystem-Linux /all /norestart
   dism.exe /online /enable-feature /featurename:VirtualMachinePlatform /all /norestart
   # Reboot, then:
   wsl --update
   ```

2. **Hyper-V not enabled (Windows Pro/Enterprise):**
   ```powershell
   Enable-WindowsOptionalFeature -Online -FeatureName Microsoft-Hyper-V -All
   # Reboot required
   ```

3. **BIOS virtualization disabled:**
   - Enter BIOS → Enable Intel VT-x / AMD-V
   - Enable VT-d if available

4. **Docker Desktop hung:**
   ```powershell
   # Kill and restart
   Get-Process "Docker Desktop" | Stop-Process -Force
   Start-Process "C:\Program Files\Docker\Docker\Docker Desktop.exe"
   ```

5. **Use without Docker entirely:**
   - See [Prerequisites — If Docker is unavailable](#if-docker-is-unavailable) section

### Kafka not receiving data

```bash
# 1. Check if ingestion service is running
docker logs qs-ingestion --tail 20

# 2. Check if Binance WS is connected
docker logs qs-ingestion 2>&1 | grep -i "websocket\|connected\|error"

# 3. Check if topic exists
docker exec qs-kafka kafka-topics --bootstrap-server localhost:9092 --list

# 4. Check topic has data
docker exec qs-kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic ticks

# 5. If no data, check Schema Registry connectivity
curl http://localhost:8081/subjects
```

**Common causes:**
- Schema Registry not ready when ingestion starts → restart ingestion: `docker restart qs-ingestion`
- Binance WebSocket blocked by firewall/VPN → check network connectivity
- Kafka not healthy yet → wait for `docker-compose ps` to show healthy

### Redis empty (no feature keys)

```bash
# 1. Confirm Flink is running and consuming
curl -s http://localhost:8083/jobs/overview

# 2. Check Flink logs for Redis connection errors
docker logs qs-flink-taskmanager --tail 30 | grep -i "redis\|error\|exception"

# 3. Confirm ticks are in Kafka (data must exist before features are computed)
docker exec qs-kafka kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic ticks

# 4. Wait for first window to fire (60s window needs 60s of data)
# Features won't appear until the first sliding window completes
sleep 65
docker exec qs-redis redis-cli KEYS "feature:*"
```

**Common causes:**
- Flink hasn't processed a full window yet (takes 60s after first event)
- Redis connection refused → check Redis container: `docker logs qs-redis`
- No data in Kafka (ingestion issue) → see above

### Flink not processing

```bash
# 1. Check job status
curl -s http://localhost:8083/jobs/overview | python -m json.tool

# 2. Check for exceptions
JOB_ID=$(curl -s http://localhost:8083/jobs/overview | python -c "import sys,json; j=json.load(sys.stdin); print(j['jobs'][0]['jid'] if j['jobs'] else 'NO_JOBS')")
curl -s "http://localhost:8083/jobs/$JOB_ID/exceptions" | python -m json.tool

# 3. Check TaskManager logs
docker logs qs-flink-taskmanager --tail 50

# 4. Restart Flink
docker restart qs-flink-jobmanager
sleep 10
docker restart qs-flink-taskmanager
```

**Common causes:**
- Kafka not ready when Flink started → restart Flink after Kafka is healthy
- Schema Registry unreachable → check `SCHEMA_REGISTRY_URL` env var
- Checkpoint storage full → check disk space in container

### ClickHouse empty

```bash
# 1. Confirm database and table exist
docker exec qs-clickhouse clickhouse-client --query "SHOW TABLES FROM quantstream"

# 2. Check if Flink is writing
docker logs qs-flink-taskmanager 2>&1 | grep -i "clickhouse"

# 3. Check ClickHouse server health
curl -s http://localhost:8123/ping

# 4. ClickHouse uses batch inserts (100 rows OR 5s) — may need to wait
sleep 10
docker exec qs-clickhouse clickhouse-client \
  --query "SELECT count() FROM quantstream.features"
```

---

## Known Limitations

| # | Limitation | Impact | Workaround |
|---|-----------|--------|------------|
| 1 | Redis + ClickHouse sinks are at-least-once | Duplicates possible during Flink failover | Consistency-checker detects them; use ReplacingMergeTree for auto-dedup |
| 2 | Single Kafka broker | No fault tolerance for broker failure | Production: deploy 3+ brokers with RF=3, min.insync.replicas=2 |
| 3 | No TLS/authentication | All endpoints open, no encryption | Add Spring Security, Kafka SASL, Redis AUTH for production |
| 4 | ClickHouse batch may lose data on crash | Up to 100 records in memory buffer lost | Reduce batch size or add WAL; consider DLQ for failed batches |
| 5 | 2s watermark delay | Features have inherent ~2s staleness | Reduce for lower latency (increases out-of-order drops) |
| 6 | Single Flink TaskManager | No HA, parallelism limited to 4 slots | Deploy 2+ TaskManagers, increase parallelism |
| 7 | Backtest fetches all data before replay | Large ranges may OOM | Implement streaming pagination |
| 8 | Chaos service requires Docker socket | Security risk in production | Network-isolate, add RBAC, or use Kubernetes pod disruption budgets |

---

## Production Improvements

| Priority | Improvement | Effort |
|----------|-------------|--------|
| **P0** | Multi-broker Kafka (RF=3, min.insync=2) | Config change |
| **P0** | TLS + authentication on all endpoints | Medium |
| **P0** | Helm charts with autoscaling HPA | Medium |
| **P1** | ReplacingMergeTree for ClickHouse dedup | Schema change |
| **P1** | Flink exactly-once ClickHouse sink (2PC) | High |
| **P1** | Multiple TaskManagers + increased parallelism | Config change |
| **P1** | CI/CD pipeline with integration tests | Medium |
| **P2** | WebSocket streaming for real-time clients | Medium |
| **P2** | Multi-timeframe features (5m, 15m, 1h) | Medium |
| **P2** | PagerDuty/Slack alerting on quality anomalies | Low |
| **P2** | Automated periodic chaos test scheduling | Low |
| **P3** | Model serving integration (ONNX/TF) | High |
| **P3** | Order book L2 features | High |

---

## Service Port Map

| Port | Service | Protocol |
|------|---------|----------|
| 8080 | Feature API | HTTP |
| 8081 | Schema Registry | HTTP |
| 8082 | Ingestion Service | HTTP |
| 8083 | Flink Web UI | HTTP |
| 8084 | Backtest Service | HTTP |
| 8085 | Validation Service | HTTP |
| 8086 | Load Generator | HTTP |
| 8087 | Consistency Checker | HTTP |
| 8088 | Chaos Service | HTTP |
| 8089 | Quality Service | HTTP |
| 9092 | Kafka (external) | TCP |
| 29092 | Kafka (internal/Docker) | TCP |
| 6379 | Redis | TCP |
| 8123 | ClickHouse HTTP | HTTP |
| 9000 | ClickHouse native | TCP |
| 2181 | ZooKeeper | TCP |

---

## Environment Variables

| Variable | Default | Used By |
|----------|---------|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | ingestion, flink, backtest, load-gen, consistency-checker |
| `SCHEMA_REGISTRY_URL` | `http://localhost:8081` | ingestion, flink, backtest, load-gen |
| `REDIS_HOST` | `localhost` | flink, feature-service, quality-service |
| `REDIS_PORT` | `6379` | flink, feature-service, quality-service |
| `CLICKHOUSE_URL` | `jdbc:clickhouse://localhost:8123/quantstream` | flink, consistency-checker, chaos-service |
| `BINANCE_SYMBOLS` | `btcusdt,ethusdt,solusdt` | ingestion |
| `SIGNAL_K_FACTOR` | `2.0` | feature-service |
| `SIGNAL_STRATEGY` | `MEAN_REVERSION` | feature-service |
| `LOADGEN_RATE` | `1000` | load-generator |
| `LOADGEN_BURST` | `false` | load-generator |
| `LOADGEN_SYMBOLS` | `BTCUSDT,ETHUSDT,SOLUSDT` | load-generator |
| `CONSISTENCY_CHECK_INTERVAL` | `60000` | consistency-checker |
| `QUALITY_SYMBOLS` | `BTCUSDT,ETHUSDT,SOLUSDT` | quality-service |

---

## License

MIT
