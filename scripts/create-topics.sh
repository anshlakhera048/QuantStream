#!/bin/bash
set -e

KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}

echo "Creating Kafka topics on $KAFKA_BOOTSTRAP..."

# Wait for Kafka to be available
MAX_RETRIES=30
RETRY_COUNT=0
until kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" --list > /dev/null 2>&1; do
    RETRY_COUNT=$((RETRY_COUNT + 1))
    if [ $RETRY_COUNT -ge $MAX_RETRIES ]; then
        echo "ERROR: Kafka not available after $MAX_RETRIES attempts"
        exit 1
    fi
    echo "Waiting for Kafka... ($RETRY_COUNT/$MAX_RETRIES)"
    sleep 2
done

echo "Creating topic: ticks (6 partitions)"
kafka-topics.sh --create --if-not-exists \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --partitions 6 \
    --replication-factor 1 \
    --topic ticks \
    --config retention.ms=86400000 \
    --config cleanup.policy=delete

echo "Creating topic: features (6 partitions)"
kafka-topics.sh --create --if-not-exists \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --partitions 6 \
    --replication-factor 1 \
    --topic features \
    --config retention.ms=86400000 \
    --config cleanup.policy=delete

echo "Creating topic: dlq (3 partitions)"
kafka-topics.sh --create --if-not-exists \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --partitions 3 \
    --replication-factor 1 \
    --topic dlq \
    --config retention.ms=604800000 \
    --config cleanup.policy=delete

echo ""
echo "Topics created successfully:"
kafka-topics.sh --list --bootstrap-server "$KAFKA_BOOTSTRAP"
