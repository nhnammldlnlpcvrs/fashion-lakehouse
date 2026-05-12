"""
Datathon 2026 — Fashion Lakehouse Pipeline DAG
Orchestrates: CSV → Kafka → Spark Bronze → Spark Silver → dbt Gold

DAG flow:
    file_sensor >> kafka_ingestion >> spark_bronze >> spark_silver >> dbt_gold

Execution strategy:
  - Kafka ingestion runs on the Spark master container (has Java 11).
  - Spark batch jobs are submitted from the Spark master container.
  - dbt runs in the Airflow container (requires dbt-spark installed).

Prerequisites:
  1. Build the JARs:  mvn clean package -f /path/to/pom.xml
  2. Start services:   docker compose up -d
  3. Install dbt-spark in airflow containers:
       docker exec datathon-airflow-scheduler pip install dbt-spark==1.7.4
"""

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor

# ── Default args ──────────────────────────────────────────────────
default_args = {
    "owner": "datathon",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(hours=2),
}

# ── Constants ─────────────────────────────────────────────────────
DATA_PATH = "/opt/data/raw"
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
SPARK_MASTER_URL = "spark://spark:7077"
SPARK_APP_JAR = "/opt/spark-apps/spark-processor-fat.jar"
INGESTION_JAR = "/opt/spark-apps/ingestion-producer-fat.jar"
DBT_PROJECT_DIR = "/opt/dbt"

S3_ENDPOINT = "http://minio:9000"
S3_ACCESS_KEY = "minioadmin"
S3_SECRET_KEY = "minioadmin"
BRONZE_PATH = "s3a://lakehouse/bronze"
SILVER_PATH = "s3a://lakehouse/silver"
CHECKPOINT_PATH = "s3a://lakehouse/checkpoints"

# All spark-submit commands run via docker exec on the Spark master.
# The Bitnami Spark image includes spark-submit and Java 11 on PATH.
DOCKER_SPARK = "docker exec datathon-spark-master"

SPARK_SUBMIT_CMD = (
    f"{DOCKER_SPARK} spark-submit "
    f"--master {SPARK_MASTER_URL} "
    f"--deploy-mode client "
    f"--driver-memory 2g "
    f"--executor-memory 2g "
    f"--executor-cores 2 "
    f"--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
    f"--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
    f"--conf spark.hadoop.fs.s3a.endpoint={S3_ENDPOINT} "
    f"--conf spark.hadoop.fs.s3a.access.key={S3_ACCESS_KEY} "
    f"--conf spark.hadoop.fs.s3a.secret.key={S3_SECRET_KEY} "
    f"--conf spark.hadoop.fs.s3a.path.style.access=true "
    f"--conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem "
    f"--conf spark.hadoop.fs.s3a.connection.ssl.enabled=false "
    f"--class com.datathon.spark.SparkProcessorApp "
    f"{SPARK_APP_JAR}"
)

# ── DAG ───────────────────────────────────────────────────────────
with DAG(
    dag_id="datathon_fashion_lakehouse_pipeline",
    default_args=default_args,
    description="End-to-end Medallion Architecture pipeline — Datathon 2026",
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["datathon", "medallion", "lakehouse"],
) as dag:

    # 0 ─ Wait for CSV files ──────────────────────────────────────
    wait_for_csv = FileSensor(
        task_id="wait_for_csv_files",
        filepath=str(Path(DATA_PATH) / "Transaction" / "orders.csv"),
        fs_conn_id="fs_default",
        poke_interval=30,
        timeout=600,
        mode="poke",
    )

    # 1 ─ Kafka ingestion: CSV → Kafka topics ─────────────────────
    # Runs on the Spark master container (has Java).
    kafka_ingestion = BashOperator(
        task_id="kafka_csv_ingestion",
        bash_command=(
            f"{DOCKER_SPARK} java -jar {INGESTION_JAR} "
            f"{DATA_PATH} {KAFKA_BOOTSTRAP_SERVERS}"
        ),
    )

    # 2 ─ Spark Bronze: Kafka → Delta Lake (append-only raw) ──────
    spark_bronze = BashOperator(
        task_id="spark_bronze_layer",
        bash_command=(
            f"{SPARK_SUBMIT_CMD} "
            f"--bronze "
            f"--kafka {KAFKA_BOOTSTRAP_SERVERS} "
            f"--bronze-path {BRONZE_PATH} "
            f"--checkpoint {CHECKPOINT_PATH} "
            f"--s3-endpoint {S3_ENDPOINT}"
        ),
        execution_timeout=timedelta(minutes=60),
    )

    # 3 ─ Spark Silver: Cleaning, joins, discount logic ───────────
    spark_silver = BashOperator(
        task_id="spark_silver_layer",
        bash_command=(
            f"{SPARK_SUBMIT_CMD} "
            f"--silver "
            f"--bronze-path {BRONZE_PATH} "
            f"--silver-path {SILVER_PATH} "
            f"--s3-endpoint {S3_ENDPOINT}"
        ),
        execution_timeout=timedelta(minutes=60),
    )

    # 4 ─ dbt Gold: Analytics models ──────────────────────────────
    dbt_gold = BashOperator(
        task_id="dbt_gold_layer",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt deps && "
            f"dbt run --models gold --profiles-dir {DBT_PROJECT_DIR}"
        ),
        env={
            "SPARK_THRIFT_HOST": "spark",
            "SPARK_THRIFT_PORT": "10000",
        },
        execution_timeout=timedelta(minutes=30),
    )

    # ── Task dependencies ─────────────────────────────────────────
    wait_for_csv >> kafka_ingestion >> spark_bronze >> spark_silver >> dbt_gold
