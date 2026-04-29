#!/bin/bash
set -e

# Seed script: Fetches recent trades from Binance REST API and produces to Kafka
# Useful for testing when WebSocket is not available

KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}
SYMBOLS=${BINANCE_SYMBOLS:-"BTCUSDT ETHUSDT SOLUSDT"}
SCHEMA_REGISTRY_URL=${SCHEMA_REGISTRY_URL:-http://localhost:8081}

echo "============================================"
echo "  QuantStream - Seed/Replay Script"
echo "============================================"
echo ""
echo "  Kafka: $KAFKA_BOOTSTRAP"
echo "  Symbols: $SYMBOLS"
echo ""

for SYMBOL in $SYMBOLS; do
    echo "Fetching recent trades for $SYMBOL..."
    
    TRADES=$(curl -s "https://api.binance.com/api/v3/trades?symbol=$SYMBOL&limit=100")
    
    if [ -z "$TRADES" ] || [ "$TRADES" == "[]" ]; then
        echo "  WARNING: No trades returned for $SYMBOL"
        continue
    fi
    
    COUNT=$(echo "$TRADES" | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo "0")
    echo "  Fetched $COUNT trades for $SYMBOL"
    
    # Convert to simple JSON messages and produce via kafka-console-producer
    echo "$TRADES" | python3 -c "
import sys, json

trades = json.load(sys.stdin)
for t in trades:
    msg = json.dumps({
        'symbol': '$SYMBOL',
        'price': float(t['price']),
        'quantity': float(t['qty']),
        'event_time': t['time']
    })
    print(msg)
" 2>/dev/null | kafka-console-producer.sh \
        --bootstrap-server "$KAFKA_BOOTSTRAP" \
        --topic ticks \
        --property "parse.key=false" 2>/dev/null
    
    echo "  Produced trades for $SYMBOL to Kafka"
done

echo ""
echo "Seed complete!"
