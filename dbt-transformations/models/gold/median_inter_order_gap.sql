{{
  config(
    materialized='table',
    file_format='delta',
    location_root='s3a://lakehouse/gold/median_inter_order_gap'
  )
}}

WITH customer_order_dates AS (
  SELECT DISTINCT
    customer_id,
    order_date
  FROM {{ source('silver_layer', 'fact_sales') }}
),

customer_with_gaps AS (
  SELECT
    customer_id,
    order_date,
    LAG(order_date) OVER (
      PARTITION BY customer_id
      ORDER BY order_date
    ) AS prev_order_date
  FROM customer_order_dates
),

inter_order_gaps AS (
  SELECT
    customer_id,
    DATEDIFF(order_date, prev_order_date) AS gap_days
  FROM customer_with_gaps
  WHERE prev_order_date IS NOT NULL
)

SELECT
  percentile_approx(gap_days, 0.5, 10000)  AS median_inter_order_gap_days,
  percentile_approx(gap_days, 0.25, 10000) AS p25_gap_days,
  percentile_approx(gap_days, 0.75, 10000) AS p75_gap_days,
  AVG(gap_days)                             AS mean_gap_days,
  MIN(gap_days)                             AS min_gap_days,
  MAX(gap_days)                             AS max_gap_days,
  COUNT(DISTINCT customer_id)               AS customers_with_multiple_orders,
  COUNT(*)                                  AS total_gaps_measured
FROM inter_order_gaps
