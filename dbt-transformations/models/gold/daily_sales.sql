{{
  config(
    materialized='table',
    file_format='delta',
    location_root='s3a://lakehouse/gold/daily_sales'
  )
}}

WITH daily_aggregates AS (
  SELECT
    order_date AS date,
    SUM(net_revenue)  AS revenue,
    SUM(line_cogs)    AS cogs,
    SUM(gross_revenue) AS gross_revenue,
    SUM(discount_amount) AS total_discounts,
    COUNT(DISTINCT order_id) AS order_count,
    SUM(quantity) AS units_sold
  FROM {{ source('silver_layer', 'fact_sales') }}
  GROUP BY order_date
)

SELECT
  date,
  ROUND(revenue, 2)   AS revenue,
  ROUND(cogs, 2)      AS cogs,
  ROUND(revenue - cogs, 2) AS gross_profit,
  ROUND(gross_revenue, 2)  AS gross_revenue,
  ROUND(total_discounts, 2) AS total_discounts,
  order_count,
  units_sold,
  CASE
    WHEN gross_revenue > 0 THEN ROUND((total_discounts / gross_revenue) * 100, 2)
    ELSE 0
  END AS discount_rate_pct
FROM daily_aggregates
ORDER BY date
