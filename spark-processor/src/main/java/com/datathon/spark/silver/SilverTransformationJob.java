package com.datathon.spark.silver;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.spark.sql.functions.*;

public class SilverTransformationJob {
    private static final Logger log = LoggerFactory.getLogger(SilverTransformationJob.class);

    private final SparkSession spark;
    private final String bronzePath;
    private final String silverPath;

    public SilverTransformationJob(SparkSession spark, String bronzePath, String silverPath) {
        this.spark = spark;
        this.bronzePath = bronzePath;
        this.silverPath = silverPath;
    }

    public void execute() {
        parseAndRegisterBronzeTables();
        cleanCustomers();
        buildFactSales();
        log.info("Silver layer transformation complete");
    }

    private void parseAndRegisterBronzeTables() {
        log.info("Registering Bronze tables as parsed views...");

        registerParsedView("bronze_products",
            "product_id INT, product_name STRING, category STRING, segment STRING, " +
            "size STRING, color STRING, price DECIMAL(18,4), cogs DECIMAL(18,4)");

        registerParsedView("bronze_orders",
            "order_id BIGINT, order_date DATE, customer_id BIGINT, zip STRING, " +
            "order_status STRING, payment_method STRING, device_type STRING, order_source STRING");

        registerParsedView("bronze_order_items",
            "order_id BIGINT, product_id INT, quantity INT, unit_price DECIMAL(18,4), " +
            "discount_amount DECIMAL(18,4), promo_id INT, promo_id_2 INT");

        registerParsedView("bronze_payments",
            "order_id BIGINT, payment_method STRING, payment_value DECIMAL(18,4), installments INT");

        registerParsedView("bronze_customers",
            "customer_id BIGINT, zip STRING, city STRING, signup_date DATE, " +
            "gender STRING, age_group STRING, acquisition_channel STRING");

        registerParsedView("bronze_promotions",
            "promo_id INT, promo_name STRING, promo_type STRING, discount_value DECIMAL(18,4), " +
            "start_date DATE, end_date DATE, applicable_category STRING, promo_channel STRING, " +
            "stackable_flag STRING, min_order_value DECIMAL(18,4)");

        registerParsedView("bronze_returns",
            "return_id BIGINT, order_id BIGINT, product_id INT, return_date DATE, " +
            "return_reason STRING, return_quantity INT, refund_amount DECIMAL(18,4)");

        registerParsedView("bronze_shipments",
            "order_id BIGINT, ship_date DATE, delivery_date DATE, shipping_fee DECIMAL(18,4)");

        registerParsedView("bronze_reviews",
            "review_id BIGINT, order_id BIGINT, product_id INT, customer_id BIGINT, " +
            "review_date DATE, rating INT, review_title STRING");
    }

    private void registerParsedView(String tableName, String schema) {
        String tablePath = bronzePath + "/" + tableName;
        try {
            Dataset<Row> raw = spark.read().format("delta").load(tablePath);
            Dataset<Row> parsed = raw
                .select(functions.from_json(col("json_body"), lit(schema)).as("data"))
                .select("data.*");
            parsed.createOrReplaceTempView(tableName);
            log.info("  {} registered ({} rows)", tableName, parsed.count());
        } catch (Exception e) {
            log.warn("  {} not found or empty, skipping", tableName);
        }
    }

    private void cleanCustomers() {
        log.info("Cleaning customers (null gender/age_group)...");

        try {
            Dataset<Row> customers = spark.table("bronze_customers");

            Dataset<Row> cleaned = customers
                .withColumn("gender",
                    when(col("gender").isNull().or(col("gender").equalTo("")), lit("Unknown"))
                        .otherwise(col("gender")))
                .withColumn("age_group",
                    when(col("age_group").isNull().or(col("age_group").equalTo("")), lit("Unknown"))
                        .otherwise(col("age_group")));

            cleaned.createOrReplaceTempView("dim_customers_clean");

            String writePath = silverPath + "/dim_customers";
            cleaned.write().format("delta").mode("overwrite").save(writePath);

            log.info("  dim_customers written to {}", writePath);
        } catch (Exception e) {
            log.warn("  Could not clean customers: {}", e.getMessage());
        }
    }

    private void buildFactSales() {
        log.info("Building fact_sales (orders + payments + order_items + products + promotions)...");

        try {
            // ── Step 1: Join orders ↔ payments (1:1) ──
            Dataset<Row> ordersWithPayments = spark.sql(
                "SELECT o.*, p.payment_value, p.installments " +
                "FROM bronze_orders o " +
                "LEFT JOIN bronze_payments p ON o.order_id = p.order_id");

            ordersWithPayments.createOrReplaceTempView("orders_with_payments");

            // ── Step 2: Join with order_items (1:n) ──
            Dataset<Row> orderLines = spark.sql(
                "SELECT " +
                "  owp.order_id, owp.order_date, owp.customer_id, owp.zip, " +
                "  owp.order_status, owp.payment_method, owp.device_type, owp.order_source, " +
                "  owp.payment_value, owp.installments, " +
                "  oi.product_id, oi.quantity, oi.unit_price, " +
                "  oi.discount_amount as original_discount_amount, " +
                "  oi.promo_id, oi.promo_id_2 " +
                "FROM orders_with_payments owp " +
                "INNER JOIN bronze_order_items oi ON owp.order_id = oi.order_id");

            orderLines.createOrReplaceTempView("order_lines");

            // ── Step 3: Join with products, enforce cogs < price ──
            Dataset<Row> validProducts = spark.sql(
                "SELECT product_id, product_name, category, segment, size, color, price, cogs " +
                "FROM bronze_products " +
                "WHERE cogs < price");

            validProducts.createOrReplaceTempView("valid_products");

            Dataset<Row> enrichedLines = spark.sql(
                "SELECT " +
                "  ol.*, " +
                "  vp.product_name, vp.category, vp.segment as product_segment, " +
                "  vp.size, vp.color, vp.price, vp.cogs " +
                "FROM order_lines ol " +
                "INNER JOIN valid_products vp ON ol.product_id = vp.product_id");

            enrichedLines.createOrReplaceTempView("enriched_lines");

            // ── Step 4: Calculate discount_amount from promotions ──
            // promo_id and promo_id_2 may reference the promotions table
            Dataset<Row> withDiscounts = spark.sql(
                "SELECT " +
                "  el.*, " +
                "  COALESCE(p1.promo_type, 'none') as promo1_type, " +
                "  COALESCE(p1.discount_value, 0) as promo1_value, " +
                "  COALESCE(p2.promo_type, 'none') as promo2_type, " +
                "  COALESCE(p2.discount_value, 0) as promo2_value, " +
                // Discount from promo 1
                "  CASE " +
                "    WHEN p1.promo_type = 'percentage' THEN el.quantity * el.unit_price * p1.discount_value / 100 " +
                "    WHEN p1.promo_type = 'fixed' THEN el.quantity * p1.discount_value " +
                "    ELSE 0 " +
                "  END as promo1_discount, " +
                // Discount from promo 2
                "  CASE " +
                "    WHEN p2.promo_type = 'percentage' THEN el.quantity * el.unit_price * p2.discount_value / 100 " +
                "    WHEN p2.promo_type = 'fixed' THEN el.quantity * p2.discount_value " +
                "    ELSE 0 " +
                "  END as promo2_discount " +
                "FROM enriched_lines el " +
                "LEFT JOIN bronze_promotions p1 ON el.promo_id = p1.promo_id " +
                "LEFT JOIN bronze_promotions p2 ON el.promo_id_2 = p2.promo_id");

            withDiscounts.createOrReplaceTempView("with_discounts");

            // ── Step 5: Final calculation — net revenue per line ──
            Dataset<Row> factSales = spark.sql(
                "SELECT " +
                "  order_id, order_date, customer_id, zip, " +
                "  order_status, payment_method, device_type, order_source, " +
                "  payment_value, installments, " +
                "  product_id, product_name, category, product_segment, size, color, " +
                "  quantity, unit_price, price, cogs, " +
                "  promo_id, promo_id_2, promo1_type, promo1_value, promo2_type, promo2_value, " +
                // Use calculated discount if original is 0/null; otherwise keep original
                "  CASE " +
                "    WHEN COALESCE(original_discount_amount, 0) > 0 THEN original_discount_amount " +
                "    ELSE (promo1_discount + promo2_discount) " +
                "  END as discount_amount, " +
                // Net revenue = quantity * unit_price - discount_amount
                "  ROUND(quantity * unit_price - " +
                "    CASE " +
                "      WHEN COALESCE(original_discount_amount, 0) > 0 THEN original_discount_amount " +
                "      ELSE (promo1_discount + promo2_discount) " +
                "    END, 4) as net_revenue, " +
                // COGS for the line
                "  ROUND(quantity * cogs, 4) as line_cogs, " +
                "  ROUND(quantity * unit_price, 4) as gross_revenue " +
                "FROM with_discounts");

            // ── Step 6: Write to Silver Delta, partitioned by order_date ──
            String factSalesPath = silverPath + "/fact_sales";
            factSales.write()
                .format("delta")
                .mode("overwrite")
                .partitionBy("order_date")
                .save(factSalesPath);

            factSales.createOrReplaceTempView("fact_sales");

            long rowCount = factSales.count();
            log.info("  fact_sales: {} rows written to {} (partitioned by order_date)", rowCount, factSalesPath);

        } catch (Exception e) {
            log.error("  Failed to build fact_sales: {}", e.getMessage(), e);
            throw new RuntimeException("Silver fact_sales build failed", e);
        }
    }
}
