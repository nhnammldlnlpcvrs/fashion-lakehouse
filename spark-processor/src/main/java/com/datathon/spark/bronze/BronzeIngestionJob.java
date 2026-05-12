package com.datathon.spark.bronze;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class BronzeIngestionJob {
    private static final Logger log = LoggerFactory.getLogger(BronzeIngestionJob.class);

    private static final Map<String, String> TOPIC_TABLE_MAP = new LinkedHashMap<>();
    static {
        TOPIC_TABLE_MAP.put("raw_products",      "bronze_products");
        TOPIC_TABLE_MAP.put("raw_customers",     "bronze_customers");
        TOPIC_TABLE_MAP.put("raw_geography",     "bronze_geography");
        TOPIC_TABLE_MAP.put("raw_promotions",    "bronze_promotions");
        TOPIC_TABLE_MAP.put("raw_orders",        "bronze_orders");
        TOPIC_TABLE_MAP.put("raw_order_items",   "bronze_order_items");
        TOPIC_TABLE_MAP.put("raw_payments",      "bronze_payments");
        TOPIC_TABLE_MAP.put("raw_returns",       "bronze_returns");
        TOPIC_TABLE_MAP.put("raw_reviews",       "bronze_reviews");
        TOPIC_TABLE_MAP.put("raw_shipments",     "bronze_shipments");
        TOPIC_TABLE_MAP.put("raw_inventory",     "bronze_inventory");
        TOPIC_TABLE_MAP.put("raw_web_traffic",   "bronze_web_traffic");
        TOPIC_TABLE_MAP.put("raw_sales",         "bronze_sales");
    }

    private final SparkSession spark;
    private final String kafkaBootstrapServers;
    private final String bronzePath;
    private final String checkpointPath;

    public BronzeIngestionJob(SparkSession spark, String kafkaBootstrapServers,
                              String bronzePath, String checkpointPath) {
        this.spark = spark;
        this.kafkaBootstrapServers = kafkaBootstrapServers;
        this.bronzePath = bronzePath;
        this.checkpointPath = checkpointPath;
    }

    public void execute() {
        for (Map.Entry<String, String> entry : TOPIC_TABLE_MAP.entrySet()) {
            String topic = entry.getKey();
            String tableName = entry.getValue();
            String tablePath = bronzePath + "/" + tableName;

            log.info("Bronze ingestion: {} → {}", topic, tablePath);

            try {
                Dataset<Row> kafkaStream = spark.readStream()
                    .format("kafka")
                    .option("kafka.bootstrap.servers", kafkaBootstrapServers)
                    .option("subscribe", topic)
                    .option("startingOffsets", "earliest")
                    .option("failOnDataLoss", "false")
                    .option("maxOffsetsPerTrigger", 200000L)
                    .load();

                Dataset<Row> jsonDF = kafkaStream
                    .selectExpr("CAST(value AS STRING) as json_body",
                                "CAST(key AS STRING) as kafka_key",
                                "topic",
                                "partition",
                                "offset",
                                "timestamp as kafka_timestamp")
                    .select(
                        org.apache.spark.sql.functions.col("json_body"),
                        org.apache.spark.sql.functions.col("kafka_key"),
                        org.apache.spark.sql.functions.col("topic"),
                        org.apache.spark.sql.functions.col("partition"),
                        org.apache.spark.sql.functions.col("offset"),
                        org.apache.spark.sql.functions.col("kafka_timestamp"),
                        org.apache.spark.sql.functions.current_timestamp().as("ingested_at")
                    );

                StreamingQuery query = jsonDF.writeStream()
                    .format("delta")
                    .outputMode("append")
                    .option("checkpointLocation", checkpointPath + "/" + tableName)
                    .option("path", tablePath)
                    .trigger(Trigger.AvailableNow())
                    .start();

                query.awaitTermination(TimeUnit.MINUTES.toMillis(30));

                long rowCount = spark.read().format("delta").load(tablePath).count();
                log.info("  {}: {} rows written to Delta", tableName, rowCount);

            } catch (Exception e) {
                log.error("  Failed to process topic {}: {}", topic, e.getMessage(), e);
                throw new RuntimeException("Bronze ingestion failed for topic: " + topic, e);
            }
        }
        log.info("Bronze layer ingestion complete");
    }
}
