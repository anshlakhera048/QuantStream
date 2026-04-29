#!/bin/bash
# QuantStream System Report
# Collects throughput, latency, duplicate rate, data loss, and recovery metrics
set -euo pipefail

FEATURE_API="${FEATURE_API_URL:-http://localhost:8080}"
CONSISTENCY_API="${CONSISTENCY_API_URL:-http://localhost:8087}"
QUALITY_API="${QUALITY_API_URL:-http://localhost:8089}"
CHAOS_API="${CHAOS_API_URL:-http://localhost:8088}"
LOADGEN_API="${LOADGEN_API_URL:-http://localhost:8086}"
FLINK_API="${FLINK_API_URL:-http://localhost:8083}"

REPORT_FILE="system-report-$(date +%Y%m%d_%H%M%S).txt"

section() { echo "" >> "$REPORT_FILE"; echo "══════════════════════════════════════" >> "$REPORT_FILE"; echo "  $1" >> "$REPORT_FILE"; echo "══════════════════════════════════════" >> "$REPORT_FILE"; }
line() { echo "  $*" >> "$REPORT_FILE"; }

echo "QuantStream System Report" > "$REPORT_FILE"
echo "Generated: $(date)" >> "$REPORT_FILE"
echo "" >> "$REPORT_FILE"

# --- Throughput ---
section "THROUGHPUT"

LOADGEN_STATUS=$(curl -sf "$LOADGEN_API/loadgen/status" 2>/dev/null || echo '{"status":"UNREACHABLE"}')
line "Load Generator: $LOADGEN_STATUS"

# Flink throughput from metrics
FLINK_METRICS=$(curl -sf "$FEATURE_API/actuator/prometheus" 2>/dev/null | grep -E "events_processed|events_per_second" | head -5 || echo "N/A")
line "Flink Metrics:"
echo "$FLINK_METRICS" | while read -r m; do line "  $m"; done

# --- Latency ---
section "LATENCY"

E2E_LATENCY=$(curl -sf "$FEATURE_API/actuator/prometheus" 2>/dev/null | grep -E "feature_e2e_latency" | head -5 || echo "N/A")
line "End-to-End Latency:"
echo "$E2E_LATENCY" | while read -r m; do line "  $m"; done

API_LATENCY=$(curl -sf "$FEATURE_API/actuator/prometheus" 2>/dev/null | grep -E "http_server_requests.*quantile" | head -5 || echo "N/A")
line "API Latency:"
echo "$API_LATENCY" | while read -r m; do line "  $m"; done

# --- Duplicate Rate ---
section "DUPLICATE RATE"

DUPLICATES=$(curl -sf "$CONSISTENCY_API/validation/duplicates" 2>/dev/null || echo '{"status":"UNREACHABLE"}')
line "Duplicate Report: $DUPLICATES"

# --- Data Loss ---
section "DATA LOSS"

LOSS=$(curl -sf "$CONSISTENCY_API/validation/loss" 2>/dev/null || echo '{"status":"UNREACHABLE"}')
line "Loss Report: $LOSS"

# --- Recovery Times ---
section "RECOVERY TIMES"

RECOVERY=$(curl -sf "$CHAOS_API/recovery/reports" 2>/dev/null || echo '{"status":"UNREACHABLE"}')
line "Recovery Reports: $RECOVERY"

# --- Quality Anomalies ---
section "DATA QUALITY"

ANOMALIES=$(curl -sf "$QUALITY_API/quality/anomalies" 2>/dev/null || echo '{"status":"UNREACHABLE"}')
line "Anomalies: $ANOMALIES"

# --- Flink Job Status ---
section "FLINK STATUS"

FLINK_JOBS=$(curl -sf "$FLINK_API/jobs/overview" 2>/dev/null || echo '{"status":"UNREACHABLE"}')
line "Jobs: $FLINK_JOBS"

# --- Checkpoint Stats ---
section "CHECKPOINT STATS"

CHECKPOINT_METRICS=$(curl -sf "$FEATURE_API/actuator/prometheus" 2>/dev/null | grep -E "checkpoint" | head -10 || echo "N/A")
line "Checkpoint Metrics:"
echo "$CHECKPOINT_METRICS" | while read -r m; do line "  $m"; done

# --- Summary ---
section "SUMMARY"
line "Report file: $REPORT_FILE"
line "Timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ)"

echo ""
echo "Report generated: $REPORT_FILE"
cat "$REPORT_FILE"
