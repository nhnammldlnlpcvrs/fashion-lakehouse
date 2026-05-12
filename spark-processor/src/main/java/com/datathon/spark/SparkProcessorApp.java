package com.datathon.spark;

import com.datathon.spark.bronze.BronzeIngestionJob;
import com.datathon.spark.silver.SilverTransformationJob;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SparkProcessorApp {
    private static final Logger log = LoggerFactory.getLogger(SparkProcessorApp.class);

    public static void main(String[] args) {
        String layer = System.getenv().getOrDefault("SPARK_LAYER", "all");
        String kafkaBootstrapServers = System.getenv().getOrDefault(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        String bronzePath = System.getenv().getOrDefault(
            "BRONZE_PATH", "s3a://lakehouse/bronze");
        String silverPath = System.getenv().getOrDefault(
            "SILVER_PATH", "s3a://lakehouse/silver");
        String checkpointPath = System.getenv().getOrDefault(
            "CHECKPOINT_PATH", "s3a://lakehouse/checkpoints");
        String s3Endpoint = System.getenv().getOrDefault(
            "S3_ENDPOINT", "http://minio:9000");
        String s3AccessKey = System.getenv().getOrDefault(
            "S3_ACCESS_KEY", "minioadmin");
        String s3SecretKey = System.getenv().getOrDefault(
            "S3_SECRET_KEY", "minioadmin");

        for (int i = 0; i < args.length; i++) {
            if ("--bronze".equals(args[i])) layer = "bronze";
            else if ("--silver".equals(args[i])) layer = "silver";
            else if ("--all".equals(args[i])) layer = "all";
            else if ("--kafka".equals(args[i]) && i + 1 < args.length) kafkaBootstrapServers = args[++i];
            else if ("--bronze-path".equals(args[i]) && i + 1 < args.length) bronzePath = args[++i];
            else if ("--silver-path".equals(args[i]) && i + 1 < args.length) silverPath = args[++i];
            else if ("--checkpoint".equals(args[i]) && i + 1 < args.length) checkpointPath = args[++i];
            else if ("--s3-endpoint".equals(args[i]) && i + 1 < args.length) s3Endpoint = args[++i];
        }

        log.info("=== Spark Processor ===");
        log.info("Layer: {}", layer);
        log.info("Kafka: {}", kafkaBootstrapServers);
        log.info("Bronze path: {}", bronzePath);
        log.info("Silver path: {}", silverPath);
        log.info("S3 endpoint: {}", s3Endpoint);

        SparkSession spark = SparkSession.builder()
            .appName("FashionLakehouse-SparkProcessor")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.hadoop.fs.s3a.endpoint", s3Endpoint)
            .config("spark.hadoop.fs.s3a.access.key", s3AccessKey)
            .config("spark.hadoop.fs.s3a.secret.key", s3SecretKey)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.attempts.maximum", "5")
            .config("spark.hadoop.fs.s3a.connection.timeout", "10000")
            .getOrCreate();

        try {
            if ("bronze".equals(layer) || "all".equals(layer)) {
                log.info(">>> Executing Bronze Layer (Kafka → Delta)");
                BronzeIngestionJob job = new BronzeIngestionJob(spark, kafkaBootstrapServers, bronzePath, checkpointPath);
                job.execute();
            }

            if ("silver".equals(layer) || "all".equals(layer)) {
                log.info(">>> Executing Silver Layer (Cleaning + Joins + Enrichment)");
                SilverTransformationJob job = new SilverTransformationJob(spark, bronzePath, silverPath);
                job.execute();
            }

            log.info("=== Spark Processor completed successfully ===");
        } catch (Exception e) {
            log.error("Spark Processor failed", e);
            System.exit(1);
        } finally {
            spark.stop();
        }
    }
}
