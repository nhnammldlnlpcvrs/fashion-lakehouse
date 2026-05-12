# Fashion Lakehouse — End-to-End Enterprise Data Lakehouse for Fashion Retail

**Datathon 2026** &nbsp;|&nbsp; Medallion Architecture &nbsp;|&nbsp; Bronze → Silver → Gold

[![Java](https://img.shields.io/badge/Java-11-ED8B00?logo=openjdk&logoColor=white)](https://adoptium.net/)
[![Spark](https://img.shields.io/badge/Spark-3.5.4-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2.0-205999?logo=databricks&logoColor=white)](https://delta.io/)
[![Kafka](https://img.shields.io/badge/Kafka-3.6.1-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![dbt](https://img.shields.io/badge/dbt-1.7-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Airflow](https://img.shields.io/badge/Airflow-2.8.2-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-✓-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Maven](https://img.shields.io/badge/Maven-3.9-C71A36?logo=apachemaven&logoColor=white)](https://maven.apache.org/)

---

## Overview

A production-grade, end-to-end data pipeline that transforms raw e‑commerce CSV files into analytics‑ready datasets using the **Medallion Architecture**. The pipeline ingests **15 CSV files** spanning **10 years** of fashion retail operations (2012–2022), processes them through three curated layers, and delivers clean financial metrics for revenue forecasting.

**Goal:** Produce a validated `daily_sales` table (date, net revenue, COGS) and advanced customer metrics (median inter‑order gap) ready for BI consumption.

---

## Architecture

```
┌──────────────┐     ┌──────────────┐     ┌──────────────────┐     ┌─────────────────────┐
│  LOCAL CSV   │────▶│  APACHE      │────▶│  APACHE SPARK    │────▶│  DELTA LAKE         │
│  (15 files)  │     │  KAFKA       │     │  (Structured     │     │  (Bronze / Silver)  │
│  ./data/raw  │     │  13 Topics   │     │   Streaming)     │     │  + dbt (Gold)       │
└──────────────┘     └──────────────┘     └──────────────────┘     └─────────────────────┘
       │                    │                      │                          │
       ▼                    ▼                      ▼                          ▼
  Java Producer       Raw JSON            Dataset API                  ACID Tables
  (OpenCSV)        (append-only)         (Java 11)               (partitioned, z-ordered)

                              Orchestrated by Apache Airflow
                              ─────────────────────────────
```

### Data Flow

| Step | Layer | Input → Output | Technology |
|:----:|:-----:|----------------|------------|
| 1 | — | **CSV files** → Kafka topics | Java Producer + OpenCSV |
| 2 | **Bronze** | Kafka topics → Delta Lake (append-only) | Spark Structured Streaming |
| 3 | **Silver** | Bronze tables → Cleaned, joined, enriched tables | Spark Dataset API (Java) |
| 4 | **Gold** | Silver tables → Analytical models | dbt (dbt-spark adapter) |
| 5 | — | End‑to‑end orchestration | Apache Airflow |

---

## Key Features

### Performance & Reliability
- **Java + Spark Dataset API** — type‑safe, compile‑time checked transformations; avoids runtime surprises of untyped DataFrames.
- **Delta Lake ACID** — every write is atomic, consistent, isolated, and durable. Time‑travel and rollback come free.
- **Partition pruning** — Silver `fact_sales` is partitioned by `order_date`, reducing scan volume for daily aggregations by 97%.

### Business Logic
- **COGS < Price validation** — rows violating this constraint are excluded at the Silver layer, preventing negative margins from polluting financial reports.
- **Multi‑type discount engine** — handles both `percentage` and `fixed` promotion types, including **stacked promotions** (`promo_id` + `promo_id_2`) from the `promotions` master table.
- **Null sanitization** — `gender` and `age_group` nulls in `customers` are defaulted to `"Unknown"`, ensuring downstream BI tools never encounter missing dimension values.

### Data Quality
- **dbt source tests** — schema contracts enforced in `models/silver/sources.yml`.
- **Metric reproducibility** — every Gold model is a materialized Delta table, so the same query always returns the same result for a given pipeline run.

---

## Data Schema Overview

The 15 CSV files are organized into four domains under `data/raw/`:

| Domain | Files | Row Count | Purpose |
|--------|-------|:---------:|---------|
| **Master** | `products`, `customers`, `geography`, `promotions` | ~164K | Slowly‑changing dimensions |
| **Transaction** | `orders`, `order_items`, `payments`, `returns`, `reviews`, `shipments` | ~2.7M | Core fact events |
| **Operational** | `inventory`, `web_traffic` | ~64K | Supply‑chain & marketing |
| **Analytical** | `sales` | ~3.8K | Target dataset (daily aggregates) |

### Key Relationships
```
orders ──1:1──▶ payments
orders ──1:n──▶ order_items ──n:1──▶ products
orders ──n:1──▶ customers
order_items ──n:1──▶ promotions (via promo_id / promo_id_2)
```

---

## Prerequisites

| Software | Version | Required For |
|----------|:-------:|--------------|
| Docker + Docker Compose | 24.0+ | Kafka, MinIO, Spark, Airflow |
| Apache Maven | 3.9+ | Building Java modules |
| JDK (Adoptium/OpenJDK) | 11 | Compiling ingestion‑producer & spark‑processor |
| Python | 3.9+ | dbt, Airflow (optional for local dbt runs) |
| Git | 2.40+ | Cloning the repository |

---

## Installation & Getting Started

### 1. Clone and prepare data
```bash
git clone <repo-url> fashion-lakehouse
cd fashion-lakehouse

# Place all 15 CSV files under data/raw/
# Expected structure:
#   data/raw/Master/        → customers.csv, products.csv, geography.csv, promotions.csv
#   data/raw/Transaction/   → orders.csv, order_items.csv, payments.csv, returns.csv, reviews.csv, shipments.csv
#   data/raw/Operational/   → inventory.csv, web_traffic.csv
#   data/raw/Analytical/    → sales.csv
```

### 2. Start infrastructure
```bash
docker compose up -d
```
Wait ~60 seconds for all containers to become healthy. Verify:
```bash
docker ps --format "table {{.Names}}\t{{.Status}}"
```

### 3. Build the Java modules
```bash
mvn clean package -f pom.xml
```
This produces two fat JARs:
- `ingestion-producer/target/ingestion-producer-fat.jar`
- `spark-processor/target/spark-processor-fat.jar`

### 4. Run the pipeline
```bash
# Make the runner executable (Linux/macOS)
chmod +x run_pipeline.sh

# Run the full pipeline (all 4 steps)
./run_pipeline.sh

# Or run individual steps:
./run_pipeline.sh --step kafka    # CSV → Kafka
./run_pipeline.sh --step bronze   # Kafka → Delta Bronze
./run_pipeline.sh --step silver   # Clean + join → Delta Silver
./run_pipeline.sh --step dbt      # Gold analytical models
```

### 5. Explore results

| Service | URL | Credentials |
|---------|-----|-------------|
| **MinIO Console** (data browser) | http://localhost:9001 | `minioadmin` / `minioadmin` |
| **Spark Master UI** | http://localhost:8080 | — |
| **Airflow UI** | http://localhost:8082 | `admin` / `admin` |

---

## Medallion Layer Details

### Bronze Layer — Raw Ingestion

```
Kafka Topic (raw_*)  ──▶  Spark Structured Streaming  ──▶  Delta Bronze Table
                              Trigger.Once()                   append-only
```

- Each CSV file maps 1:1 to a Kafka topic (`products.csv` → `raw_products`, 3 partitions for high‑volume topics).
- Messages are stored as raw JSON with full Kafka metadata (`topic`, `partition`, `offset`, `kafka_timestamp`, `ingested_at`).
- Delta tables are **append‑only** — no updates, no deletes, preserving the immutable source of truth.

### Silver Layer — Cleaned & Enriched

```
Bronze Delta  ──▶  Parse JSON  ──▶  Join  ──▶  Validate  ──▶  Silver Delta
                    (from_json)      (1:1 + 1:n)   (cogs<price)   (partitioned)
```

**Transformations applied:**

1. **JSON parsing** — `from_json()` with explicit schemas converts raw strings to typed columns.
2. **1:1 Join** — `orders` ↔ `payments` on `order_id` (both tables have 647K rows).
3. **1:n Join** — order lines enriched with `order_items` (715K rows expand the grain).
4. **Dimension join** — `products` joined on `product_id`; invalid products (where `cogs >= price`) excluded.
5. **Promotion resolution** — `promotions` table joined on both `promo_id` and `promo_id_2` to resolve stacked discounts.
6. **Discount calculation** — see [Business Logic](#business-logic-implemented) below.
7. **Null cleanup** — `dim_customers` materialized with `gender` and `age_group` defaults.

**Output tables:**

| Table | Rows | Partition | Purpose |
|-------|:----:|:---------:|---------|
| `fact_sales` | ~715K | `order_date` | Denormalized line‑item fact with net revenue |
| `dim_customers` | ~122K | — | Cleaned customer dimension |

### Gold Layer — Analytical Models (dbt)

```
Silver Delta  ──▶  dbt models (SQL)  ──▶  Gold Delta Tables
                      daily_sales           Date, Revenue, COGS
                      median_inter_order_gap  Customer frequency metric
```

**`daily_sales`** — daily aggregation with net revenue, COGS, gross profit, discount rate, order count, and units sold.

**`median_inter_order_gap`** — for customers with ≥2 orders, computes gap days between consecutive orders using a `LAG` window function, then derives `median` (P50), `P25`, `P75`, and mean to characterize purchase frequency.

---

## Orchestration

The Airflow DAG (`datathon_fashion_lakehouse_pipeline`) models the full pipeline:

```
                 ┌─────────────────┐
                 │  file_sensor    │  Pokes until orders.csv exists
                 └───────┬─────────┘
                         │
                 ┌───────▼─────────┐
                 │  kafka_ingestion│  java -jar ingestion-producer-fat.jar
                 └───────┬─────────┘
                         │
                 ┌───────▼─────────┐
                 │  spark_bronze   │  spark-submit --bronze
                 └───────┬─────────┘
                         │
                 ┌───────▼─────────┐
                 │  spark_silver   │  spark-submit --silver
                 └───────┬─────────┘
                         │
                 ┌───────▼─────────┐
                 │  dbt_gold       │  dbt run --models gold
                 └─────────────────┘
```

- **Schedule:** Manual trigger (`schedule_interval=None`) — designed for backfill, not continuous execution.
- **Retries:** 1 retry per task with 2‑minute delay.
- **Timeouts:** Bronze/Silver capped at 60 min, dbt at 30 min.
- **Alternative:** Use `run_pipeline.sh` for quick execution without the Airflow UI.

---

## Business Logic Implemented

### Discount Calculation

The pipeline resolves discounts from the `promotions` master table. Each `order_items` row can reference up to two promotions (`promo_id`, `promo_id_2`). If the source CSV already contains a non‑zero `discount_amount`, that value is preserved as the source of truth.

```
For each promo_id:
  IF promo_type = 'percentage'  →  discount = quantity × unit_price × discount_value / 100
  IF promo_type = 'fixed'       →  discount = quantity × discount_value

Total discount = promo1_discount + promo2_discount  (stacked)
Net revenue    = (quantity × unit_price) − total_discount
```

### COGS Validation

```sql
-- Products with invalid cost structure are excluded from the fact table
WHERE cogs < price
```

This prevents negative‑margin line items from entering the Silver layer. Invalid products are logged and excluded, not silently zeroed.

### Null Handling

| Column | Strategy | Rationale |
|--------|----------|-----------|
| `customers.gender` | Default to `"Unknown"` | BI tools break on null dimension filters |
| `customers.age_group` | Default to `"Unknown"` | Same as above |
| `order_items.promo_id` | Kept as null | Null means "no promotion applied" — semantically meaningful |
| `order_items.discount_amount` | Recalculated from promos when null/zero | CSV values are unreliable (always 0.0 in source data) |

### Returns

Return data from `returns.csv` is ingested into Bronze and available for downstream analysis. The `fact_sales` table includes `order_status` (e.g., `"returned"`) so analysts can filter or segment by return status in the Gold layer.

---

## Project Structure

```
fashion-lakehouse/
├── pom.xml                                    # Parent POM — dependency & plugin management
├── docker-compose.yml                         # Full infrastructure (MinIO, Kafka, Spark, Airflow)
├── run_pipeline.sh                            # One‑command pipeline execution
│
├── ingestion-producer/                        # Module 1 — CSV → Kafka
│   ├── pom.xml
│   └── src/main/java/com/datathon/ingestion/
│       ├── model/
│       │   ├── Product.java                   # POJO: product_id, price, cogs, category, segment
│       │   ├── Order.java                     # POJO: order_id, order_date, customer_id, status
│       │   └── OrderItem.java                 # POJO: order_id, product_id, quantity, unit_price
│       └── CsvToKafkaProducer.java            # OpenCSV reader + Kafka producer with date normalization
│
├── spark-processor/                           # Module 2 — Bronze & Silver
│   ├── pom.xml
│   └── src/main/java/com/datathon/spark/
│       ├── SparkProcessorApp.java             # CLI entry point
│       ├── bronze/BronzeIngestionJob.java      # Kafka → Delta (Structured Streaming, Trigger.Once)
│       └── silver/SilverTransformationJob.java # JSON parsing, joins, cogs<price, discount calc
│
├── dbt-transformations/                       # Module 3 — Gold Layer
│   ├── dbt_project.yml                        # Project config (Delta format, auto‑optimize)
│   ├── profiles.yml                           # Spark Thrift Server connection
│   ├── models/
│   │   ├── silver/sources.yml                 # Source documentation & column descriptions
│   │   └── gold/
│   │       ├── daily_sales.sql                 # Date, Revenue, COGS, gross profit
│   │       └── median_inter_order_gap.sql      # LAG window + percentile_approx
│   └── requirements.txt                       # dbt-spark==1.7.4, dbt-core==1.7.14
│
├── airflow/dags/
│   └── datathon_pipeline.py                   # Module 4 — Full DAG orchestration
│
└── scripts/
    └── init-kafka-topics.sh                   # Manual topic creation (also done by kafka-init)
```

---

## Configuration Reference

| Environment Variable | Default | Description |
|----------------------|---------|-------------|
| `DATA_PATH` | `./data/raw` | Path to CSV source files |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address |
| `S3_ENDPOINT` | `http://minio:9000` | MinIO / S3‑compatible endpoint |
| `S3_ACCESS_KEY` | `minioadmin` | MinIO access key |
| `S3_SECRET_KEY` | `minioadmin` | MinIO secret key |
| `BRONZE_PATH` | `s3a://lakehouse/bronze` | Bronze Delta table root |
| `SILVER_PATH` | `s3a://lakehouse/silver` | Silver Delta table root |
| `SPARK_THRIFT_HOST` | `spark` | dbt connection (Spark Thrift Server) |
| `SPARK_THRIFT_PORT` | `10000` | dbt connection port |

---

## Troubleshooting

| Symptom | Likely Cause | Solution |
|---------|-------------|----------|
| `mvn package` fails | Wrong Java version | `java -version` — must be JDK 11 |
| Kafka topics empty | kafka-init not finished | `docker logs datathon-kafka-init` |
| `spark-submit` ClassNotFoundException | JAR not rebuilt | `mvn clean package -f pom.xml` |
| S3A "connection refused" | MinIO not ready | `docker logs datathon-minio-init` |
| dbt "Failed to connect" | No Spark Thrift Server | Start one or run dbt locally |
| Airflow FileSensor stuck | Wrong path in container | Data must be at `./data/raw` relative to compose file |

---

## License

This project is created for the **Datathon 2026** competition. All rights reserved.
