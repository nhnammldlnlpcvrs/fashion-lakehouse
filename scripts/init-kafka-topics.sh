#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
# Initialize all Kafka topics and verify MinIO buckets
# Usage: ./scripts/init-kafka-topics.sh [kafka_host] [minio_host]
# ─────────────────────────────────────────────────────────────
set -euo pipefail

KAFKA="${1:-localhost:29092}"
MINIO="${2:-localhost:9000}"

TOPICS=(
    raw_products
    raw_customers
    raw_geography
    raw_promotions
    raw_orders
    raw_order_items
    raw_payments
    raw_returns
    raw_reviews
    raw_shipments
    raw_inventory
    raw_web_traffic
    raw_sales
)

HIGH_VOLUME_TOPICS=(
    raw_orders
    raw_order_items
    raw_payments
    raw_shipments
)

echo "╔══════════════════════════════════════════════════════════╗"
echo "║    Datathon 2026 — Kafka Topic Initialization           ║"
echo "╚══════════════════════════════════════════════════════════╝"
echo ""
echo "Kafka bootstrap: ${KAFKA}"
echo ""

for topic in "${TOPICS[@]}"; do
    partitions=1
    for high in "${HIGH_VOLUME_TOPICS[@]}"; do
        if [[ "$topic" == "$high" ]]; then
            partitions=3
            break
        fi
    done

    echo -n "  Creating topic '${topic}' (partitions=${partitions})... "

    if kafka-topics --bootstrap-server "${KAFKA}" \
        --create --if-not-exists \
        --topic "${topic}" \
        --partitions "${partitions}" \
        --replication-factor 1 \
        2>/dev/null; then
        echo "OK"
    else
        echo "FAILED (may already exist or Kafka unreachable)"
    fi
done

echo ""
echo "=== Registered topics ==="
kafka-topics --bootstrap-server "${KAFKA}" --list 2>/dev/null || echo "(Kafka not reachable)"
echo ""

# ── Verify MinIO ──────────────────────────────────────────────
echo "=== Checking MinIO buckets ==="
if command -v mc &> /dev/null; then
    mc alias set local "http://${MINIO}" minioadmin minioadmin 2>/dev/null || true
    mc ls local/lakehouse/ 2>/dev/null || echo "  (MinIO not reachable or mc not configured)"
else
    echo "  (mc CLI not available — install minio-client to verify)"
fi

echo ""
echo "Initialization complete."
