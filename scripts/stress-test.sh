#!/bin/bash
#
# QuantStream Stress Test Script
# Starts the load generator and monitors system metrics.
#
# Usage: ./scripts/stress-test.sh [rate] [duration_seconds] [burst]
#   rate             - events/sec (default: 5000)
#   duration_seconds - how long to run (default: 60)
#   burst            - enable burst mode: true/false (default: false)
#

set -euo pipefail

RATE="${1:-5000}"
DURATION="${2:-60}"
BURST="${3:-false}"

LOADGEN_URL="${LOADGEN_URL:-http://localhost:8086}"
FEATURE_URL="${FEATURE_URL:-http://localhost:8080}"
FLINK_URL="${FLINK_URL:-http://localhost:8083}"

echo "╔══════════════════════════════════════════════════════╗"
echo "║         QuantStream Stress Test                      ║"
echo "╠══════════════════════════════════════════════════════╣"
echo "║  Rate:     ${RATE} events/sec"
echo "║  Duration: ${DURATION}s"
echo "║  Burst:    ${BURST}"
echo "╚══════════════════════════════════════════════════════╝"
echo ""

# Configure load generator
echo "[1/5] Configuring load generator..."
curl -s -X POST "${LOADGEN_URL}/loadgen/config?rate=${RATE}&burst=${BURST}" | python3 -m json.tool 2>/dev/null || \
    curl -s -X POST "${LOADGEN_URL}/loadgen/config?rate=${RATE}&burst=${BURST}"
echo ""

# Start load generator
echo "[2/5] Starting load generator..."
curl -s -X POST "${LOADGEN_URL}/loadgen/start" | python3 -m json.tool 2>/dev/null || \
    curl -s -X POST "${LOADGEN_URL}/loadgen/start"
echo ""

START_TIME=$(date +%s)
echo "[3/5] Monitoring for ${DURATION}s..."
echo "─────────────────────────────────────────────────"
printf "%-10s %-12s %-12s %-12s %-12s\n" "Time(s)" "Generated" "Throughput" "Latency" "Errors"
echo "─────────────────────────────────────────────────"

PREV_GENERATED=0
INTERVAL=5

while true; do
    ELAPSED=$(( $(date +%s) - START_TIME ))
    if [ "$ELAPSED" -ge "$DURATION" ]; then
        break
    fi

    sleep $INTERVAL

    # Get load generator status
    STATUS=$(curl -s "${LOADGEN_URL}/loadgen/status" 2>/dev/null || echo '{}')
    GENERATED=$(echo "$STATUS" | grep -o '"totalGenerated":[0-9]*' | cut -d: -f2 || echo "0")

    # Compute throughput
    DELTA=$(( GENERATED - PREV_GENERATED ))
    THROUGHPUT=$(( DELTA / INTERVAL ))
    PREV_GENERATED=$GENERATED

    # Get feature-service metrics (end-to-end latency)
    METRICS=$(curl -s "${FEATURE_URL}/actuator/prometheus" 2>/dev/null || echo "")
    E2E_LATENCY=$(echo "$METRICS" | grep 'feature_e2e_latency_ms_mean' | awk '{print $2}' || echo "N/A")
    ERRORS=$(echo "$METRICS" | grep 'feature_redis_fallback_total' | awk '{print $2}' || echo "0")

    printf "%-10s %-12s %-12s %-12s %-12s\n" "${ELAPSED}s" "$GENERATED" "${THROUGHPUT}/s" "${E2E_LATENCY:-N/A}ms" "$ERRORS"
done

echo "─────────────────────────────────────────────────"
echo ""

# Stop load generator
echo "[4/5] Stopping load generator..."
STOP_RESULT=$(curl -s -X POST "${LOADGEN_URL}/loadgen/stop" 2>/dev/null)
echo "$STOP_RESULT" | python3 -m json.tool 2>/dev/null || echo "$STOP_RESULT"
echo ""

# Final summary
echo "[5/5] Final metrics summary:"
echo "─────────────────────────────────────────────────"

# Feature service metrics
echo ""
echo "Feature Service:"
curl -s "${FEATURE_URL}/actuator/prometheus" 2>/dev/null | grep -E "feature_e2e_latency|feature_api_latency|signal_api_latency|feature_redis_fallback" | head -20 || echo "  (unavailable)"

# Flink metrics (if accessible)
echo ""
echo "Flink Dashboard: ${FLINK_URL}"
echo ""

echo "╔══════════════════════════════════════════════════════╗"
echo "║  Stress test complete                                ║"
echo "╚══════════════════════════════════════════════════════╝"
