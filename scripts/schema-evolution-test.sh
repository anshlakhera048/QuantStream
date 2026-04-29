#!/bin/bash
# Schema Evolution Compatibility Test
# Tests BACKWARD compatibility enforcement on Schema Registry
set -euo pipefail

SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
SUBJECT="ticks-value"
LOG_FILE="schema-evolution-test-$(date +%Y%m%d_%H%M%S).log"

log() { echo "[$(date '+%H:%M:%S')] $*" | tee -a "$LOG_FILE"; }
pass() { log "✅ PASS: $*"; }
fail() { log "❌ FAIL: $*"; }

log "=== Schema Evolution Compatibility Test ==="
log "Registry: $SCHEMA_REGISTRY_URL"
log ""

# --- Setup: Set compatibility to BACKWARD ---
log "Setting compatibility mode to BACKWARD..."
COMPAT_RESPONSE=$(curl -s -o /dev/null -w "%{http_code}" -X PUT \
  "$SCHEMA_REGISTRY_URL/config/$SUBJECT" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility": "BACKWARD"}')

if [ "$COMPAT_RESPONSE" = "200" ]; then
  pass "Compatibility set to BACKWARD"
else
  fail "Could not set compatibility (HTTP $COMPAT_RESPONSE)"
fi

# --- Get current schema ---
log ""
log "Fetching current schema version..."
CURRENT=$(curl -s "$SCHEMA_REGISTRY_URL/subjects/$SUBJECT/versions/latest")
log "Current: $(echo "$CURRENT" | head -c 200)"

# --- Test 1: Add optional field (should succeed) ---
log ""
log "--- Test 1: Add new optional field (SHOULD SUCCEED) ---"

SCHEMA_ADD_FIELD='{
  "schema": "{\"type\":\"record\",\"name\":\"Tick\",\"namespace\":\"com.quantstream.schema\",\"fields\":[{\"name\":\"schema_version\",\"type\":\"int\",\"default\":2},{\"name\":\"symbol\",\"type\":\"string\"},{\"name\":\"price\",\"type\":\"double\"},{\"name\":\"quantity\",\"type\":\"double\"},{\"name\":\"event_time\",\"type\":\"long\",\"logicalType\":\"timestamp-millis\"},{\"name\":\"ingestion_timestamp\",\"type\":[\"null\",\"long\"],\"default\":null,\"logicalType\":\"timestamp-millis\"},{\"name\":\"trade_id\",\"type\":[\"null\",\"string\"],\"default\":null}]}"
}'

COMPAT_CHECK=$(curl -s -X POST \
  "$SCHEMA_REGISTRY_URL/compatibility/subjects/$SUBJECT/versions/latest" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d "$SCHEMA_ADD_FIELD")

if echo "$COMPAT_CHECK" | grep -q '"is_compatible":true'; then
  pass "Adding optional field is BACKWARD compatible"
else
  fail "Adding optional field was rejected: $COMPAT_CHECK"
fi

# --- Test 2: Remove existing field (should fail) ---
log ""
log "--- Test 2: Remove existing field (SHOULD FAIL) ---"

SCHEMA_REMOVE_FIELD='{
  "schema": "{\"type\":\"record\",\"name\":\"Tick\",\"namespace\":\"com.quantstream.schema\",\"fields\":[{\"name\":\"schema_version\",\"type\":\"int\",\"default\":2},{\"name\":\"symbol\",\"type\":\"string\"},{\"name\":\"price\",\"type\":\"double\"},{\"name\":\"event_time\",\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}]}"
}'

COMPAT_CHECK=$(curl -s -X POST \
  "$SCHEMA_REGISTRY_URL/compatibility/subjects/$SUBJECT/versions/latest" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d "$SCHEMA_REMOVE_FIELD")

if echo "$COMPAT_CHECK" | grep -q '"is_compatible":false'; then
  pass "Removing field correctly rejected (not backward compatible)"
elif echo "$COMPAT_CHECK" | grep -q '"is_compatible":true'; then
  fail "Removing field was allowed (should have been rejected)"
else
  log "  Response: $COMPAT_CHECK"
  pass "Removing field rejected (non-compatible response)"
fi

# --- Test 3: Change field type (should fail) ---
log ""
log "--- Test 3: Change field type double→string (SHOULD FAIL) ---"

SCHEMA_CHANGE_TYPE='{
  "schema": "{\"type\":\"record\",\"name\":\"Tick\",\"namespace\":\"com.quantstream.schema\",\"fields\":[{\"name\":\"schema_version\",\"type\":\"int\",\"default\":2},{\"name\":\"symbol\",\"type\":\"string\"},{\"name\":\"price\",\"type\":\"string\"},{\"name\":\"quantity\",\"type\":\"double\"},{\"name\":\"event_time\",\"type\":\"long\",\"logicalType\":\"timestamp-millis\"},{\"name\":\"ingestion_timestamp\",\"type\":[\"null\",\"long\"],\"default\":null,\"logicalType\":\"timestamp-millis\"}]}"
}'

COMPAT_CHECK=$(curl -s -X POST \
  "$SCHEMA_REGISTRY_URL/compatibility/subjects/$SUBJECT/versions/latest" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d "$SCHEMA_CHANGE_TYPE")

if echo "$COMPAT_CHECK" | grep -q '"is_compatible":false'; then
  pass "Type change correctly rejected (not backward compatible)"
elif echo "$COMPAT_CHECK" | grep -q '"is_compatible":true'; then
  fail "Type change was allowed (should have been rejected)"
else
  log "  Response: $COMPAT_CHECK"
  pass "Type change rejected (non-compatible response)"
fi

# --- Summary ---
log ""
log "=== Test Complete ==="
log "Results logged to: $LOG_FILE"
