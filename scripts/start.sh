#!/bin/bash
set -e

echo "============================================"
echo "  QuantStream - Real-Time Feature Pipeline  "
echo "============================================"
echo ""

# Check prerequisites
command -v docker >/dev/null 2>&1 || { echo "ERROR: docker is not installed"; exit 1; }
command -v docker-compose >/dev/null 2>&1 || COMPOSE_CMD="docker compose" || COMPOSE_CMD="docker-compose"

if command -v docker-compose &> /dev/null; then
    COMPOSE_CMD="docker-compose"
else
    COMPOSE_CMD="docker compose"
fi

echo "[1/4] Building services..."
$COMPOSE_CMD build

echo ""
echo "[2/4] Starting infrastructure (Kafka, Redis, ClickHouse)..."
$COMPOSE_CMD up -d zookeeper kafka schema-registry redis clickhouse

echo ""
echo "[3/4] Waiting for infrastructure to be healthy..."
sleep 15

echo ""
echo "[4/4] Starting application services..."
$COMPOSE_CMD up -d

echo ""
echo "============================================"
echo "  All services started!"
echo "============================================"
echo ""
echo "  Feature API:      http://localhost:8080"
echo "  Ingestion Health: http://localhost:8082/actuator/health"
echo "  Flink Dashboard:  http://localhost:8083"
echo "  Schema Registry:  http://localhost:8081"
echo "  ClickHouse:       http://localhost:8123"
echo ""
echo "  Example API calls:"
echo "    curl http://localhost:8080/features/BTCUSDT"
echo "    curl http://localhost:8080/signal/BTCUSDT"
echo ""
echo "  Stop with: $COMPOSE_CMD down"
echo "============================================"
