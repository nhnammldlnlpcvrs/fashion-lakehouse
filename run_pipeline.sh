#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════════
# Datathon 2026 — End-to-End Pipeline Runner
# ═══════════════════════════════════════════════════════════════════
# Prerequisites:
#   1. Build JARs:   mvn clean package -f pom.xml
#   2. Start services: docker compose up -d
#   3. Verify:        docker ps (all containers healthy)
#
# Usage:
#   ./run_pipeline.sh                  # Run all steps
#   ./run_pipeline.sh --step kafka     # Run only Kafka ingestion
#   ./run_pipeline.sh --step bronze    # Run only Bronze layer
#   ./run_pipeline.sh --step silver    # Run only Silver layer
#   ./run_pipeline.sh --step dbt       # Run only dbt Gold layer
# ═══════════════════════════════════════════════════════════════════
set -euo pipefail

# ── Configuration ─────────────────────────────────────────────────
DATA_PATH="${DATA_PATH:-./data/raw}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
SPARK_MASTER_URL="${SPARK_MASTER_URL:-spark://spark:7077}"
S3_ENDPOINT="${S3_ENDPOINT:-http://minio:9000}"
S3_ACCESS_KEY="${S3_ACCESS_KEY:-minioadmin}"
S3_SECRET_KEY="${S3_SECRET_KEY:-minioadmin}"
BRONZE_PATH="s3a://lakehouse/bronze"
SILVER_PATH="s3a://lakehouse/silver"
CHECKPOINT_PATH="s3a://lakehouse/checkpoints"

SPARK_MASTER_CONTAINER="${SPARK_MASTER_CONTAINER:-datathon-spark-master}"
AIRFLOW_CONTAINER="${AIRFLOW_CONTAINER:-datathon-airflow-scheduler}"

INGESTION_JAR="/opt/spark-apps/ingestion-producer-fat.jar"
SPARK_APP_JAR="/opt/spark-apps/spark-processor-fat.jar"
DBT_PROJECT_DIR="/opt/dbt"

STEP="${1:-all}"
if [[ "$STEP" == "--step" ]]; then
    STEP="${2:-all}"
fi

# ── Colors ────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
log_info()  { echo -e "${GREEN}[INFO]${NC}  $(date '+%H:%M:%S') $*"; }
log_warn()  { echo -e "${YELLOW}[WARN]${NC}  $(date '+%H:%M:%S') $*"; }
log_error() { echo -e "${RED}[ERROR]${NC} $(date '+%H:%M:%S') $*"; }
separator() { echo -e "${YELLOW}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"; }

# ── Helpers ───────────────────────────────────────────────────────
check_data_exists() {
    if [ ! -f "$DATA_PATH/Transaction/orders.csv" ]; then
        log_error "Data not found at $DATA_PATH"
        log_error "Expected: $DATA_PATH/Transaction/orders.csv"
        log_info  "Please ensure the data/raw/ directory exists with all CSV files."
        exit 1
    fi
    log_info "Data verified at $DATA_PATH"
}

check_jar_exists() {
    local jar="$1"
    if ! docker exec "$SPARK_MASTER_CONTAINER" test -f "$jar" 2>/dev/null; then
        log_error "JAR not found in container: $jar"
        log_info  "Run 'mvn clean package -f pom.xml' first, then ensure volumes are mounted."
        exit 1
    fi
}

# ── Steps ─────────────────────────────────────────────────────────
step_kafka_ingestion() {
    separator
    log_info "STEP 1: Kafka Ingestion — CSV → Kafka Topics"
    log_info "  Source: $DATA_PATH"
    log_info "  Target: $KAFKA_BOOTSTRAP_SERVERS"
    check_data_exists
    check_jar_exists "$INGESTION_JAR"

    docker exec "$SPARK_MASTER_CONTAINER" \
        java -jar "$INGESTION_JAR" "$DATA_PATH" "$KAFKA_BOOTSTRAP_SERVERS"

    log_info "Kafka ingestion complete."
}

step_bronze_layer() {
    separator
    log_info "STEP 2: Spark Bronze Layer — Kafka → Delta Lake (append-only)"
    check_jar_exists "$SPARK_APP_JAR"

    docker exec "$SPARK_MASTER_CONTAINER" spark-submit \
        --master "$SPARK_MASTER_URL" \
        --deploy-mode client \
        --driver-memory 2g \
        --executor-memory 2g \
        --executor-cores 2 \
        --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
        --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
        --conf spark.hadoop.fs.s3a.endpoint="$S3_ENDPOINT" \
        --conf spark.hadoop.fs.s3a.access.key="$S3_ACCESS_KEY" \
        --conf spark.hadoop.fs.s3a.secret.key="$S3_SECRET_KEY" \
        --conf spark.hadoop.fs.s3a.path.style.access=true \
        --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
        --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
        --class com.datathon.spark.SparkProcessorApp \
        "$SPARK_APP_JAR" \
        --bronze \
        --kafka "$KAFKA_BOOTSTRAP_SERVERS" \
        --bronze-path "$BRONZE_PATH" \
        --checkpoint "$CHECKPOINT_PATH" \
        --s3-endpoint "$S3_ENDPOINT"

    log_info "Bronze layer complete."
}

step_silver_layer() {
    separator
    log_info "STEP 3: Spark Silver Layer — Cleaning, Joins, Discount Logic"
    check_jar_exists "$SPARK_APP_JAR"

    docker exec "$SPARK_MASTER_CONTAINER" spark-submit \
        --master "$SPARK_MASTER_URL" \
        --deploy-mode client \
        --driver-memory 2g \
        --executor-memory 2g \
        --executor-cores 2 \
        --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
        --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
        --conf spark.hadoop.fs.s3a.endpoint="$S3_ENDPOINT" \
        --conf spark.hadoop.fs.s3a.access.key="$S3_ACCESS_KEY" \
        --conf spark.hadoop.fs.s3a.secret.key="$S3_SECRET_KEY" \
        --conf spark.hadoop.fs.s3a.path.style.access=true \
        --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
        --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
        --class com.datathon.spark.SparkProcessorApp \
        "$SPARK_APP_JAR" \
        --silver \
        --bronze-path "$BRONZE_PATH" \
        --silver-path "$SILVER_PATH" \
        --s3-endpoint "$S3_ENDPOINT"

    log_info "Silver layer complete."
}

step_dbt_gold() {
    separator
    log_info "STEP 4: dbt Gold Layer — Analytical Models"
    log_info "  Models: daily_sales, median_inter_order_gap"

    # Attempt to run dbt in the Airflow container (needs dbt-spark installed).
    # If not available, fall back to local dbt.
    if docker exec "$AIRFLOW_CONTAINER" which dbt &>/dev/null; then
        docker exec -e SPARK_THRIFT_HOST=spark -e SPARK_THRIFT_PORT=10000 \
            "$AIRFLOW_CONTAINER" \
            bash -c "cd $DBT_PROJECT_DIR && dbt deps && dbt run --models gold --profiles-dir $DBT_PROJECT_DIR"
    elif command -v dbt &>/dev/null; then
        log_warn "dbt not found in Airflow container, running locally."
        SPARK_THRIFT_HOST=localhost SPARK_THRIFT_PORT=10000 \
            dbt run --models gold --profiles-dir ./dbt-transformations --project-dir ./dbt-transformations
    else
        log_error "dbt not found. Install it with: pip install dbt-spark==1.7.4"
        log_info  "Then run: dbt run --models gold --profiles-dir ./dbt-transformations --project-dir ./dbt-transformations"
        exit 1
    fi

    log_info "Gold layer complete."
}

# ── Main ──────────────────────────────────────────────────────────
echo ""
echo -e "${GREEN}╔══════════════════════════════════════════════════════════╗${NC}"
echo -e "${GREEN}║     Datathon 2026 — Fashion Lakehouse Pipeline          ║${NC}"
echo -e "${GREEN}║     Medallion Architecture: Bronze → Silver → Gold       ║${NC}"
echo -e "${GREEN}╚══════════════════════════════════════════════════════════╝${NC}"
echo ""

case "$STEP" in
    all)
        step_kafka_ingestion
        step_bronze_layer
        step_silver_layer
        step_dbt_gold
        ;;
    kafka)   step_kafka_ingestion ;;
    bronze)  step_bronze_layer ;;
    silver)  step_silver_layer ;;
    dbt)     step_dbt_gold ;;
    *)
        log_error "Unknown step: $STEP"
        log_info  "Valid steps: all, kafka, bronze, silver, dbt"
        exit 1
        ;;
esac

separator
echo ""
echo -e "${GREEN}╔══════════════════════════════════════════════════════════╗${NC}"
echo -e "${GREEN}║     Pipeline completed successfully! 🏆                 ║${NC}"
echo -e "${GREEN}╚══════════════════════════════════════════════════════════╝${NC}"
echo ""
log_info "Check results:"
log_info "  MinIO Console:  http://localhost:9001 (minioadmin / minioadmin)"
log_info "  Spark Master UI: http://localhost:8080"
log_info "  Airflow UI:      http://localhost:8082 (admin / admin)"
echo ""
