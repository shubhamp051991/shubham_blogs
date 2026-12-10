-- =====================================================================
-- HAND-WRITTEN REFERENCE. NOT GENIE MIGRATE OUTPUT.
--
-- This is an illustrative Lakeflow Spark Declarative Pipelines (SQL)
-- version of the sales_mart T-SQL group, written by hand to show one
-- possible mapping. Genie Migrate generates its own files, which will
-- differ in names, structure, and comments. Do not treat this as tool
-- output. It has not been run. Run it at your own risk.
--
-- Syntax was checked against the Lakeflow pipeline SQL reference:
--   https://docs.databricks.com/aws/en/ldp/developer/sql-ref
--   https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-create-streaming-table
--   https://docs.databricks.com/aws/en/ldp/expectations
--
-- Before running: replace <catalog> and <schema> in the landing paths,
-- and set the pipeline's target catalog and schema in pipeline settings.
-- =====================================================================


-- 1. Staging: incremental ingest of raw order files with data-quality rules.
--    Stands in for 01_stg_orders_load.sql (TRUNCATE + reload). The
--    expectations are added here as data-quality rules. The T-SQL script
--    has no equivalent checks.
CREATE OR REFRESH STREAMING TABLE stg_orders (
  CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_quantity EXPECT (quantity >= 0)        ON VIOLATION DROP ROW
)
AS
SELECT
  order_id,
  order_line_id,
  UPPER(TRIM(customer_code))                                                              AS customer_id,
  product_id,
  CAST(order_ts AS DATE)                                                                  AS order_date,
  COALESCE(quantity, 0)                                                                   AS quantity,
  unit_price,
  COALESCE(discount_pct, 0)                                                               AS discount_pct,
  ROUND(COALESCE(quantity, 0) * unit_price * (1 - COALESCE(discount_pct, 0) / 100.0), 2) AS net_amount,
  COALESCE(order_status, 'UNKNOWN')                                                       AS order_status
FROM STREAM read_files(
  '/Volumes/<catalog>/<schema>/landing/orders/',
  format => 'parquet'
);


-- 2. Customer dimension: latest row per customer, recomputed on each refresh.
--    Stands in for 02_dim_customer.sql. IDENTITY surrogate keys don't carry
--    over, so customer_id is used as the natural key.
CREATE OR REFRESH MATERIALIZED VIEW dim_customer AS
SELECT
  ranked.customer_id,
  ranked.customer_name,
  ranked.region AS customer_region,
  ranked.segment
FROM (
  SELECT
    UPPER(TRIM(customer_code)) AS customer_id,
    customer_name,
    region,
    segment,
    ROW_NUMBER() OVER (PARTITION BY UPPER(TRIM(customer_code)) ORDER BY updated_at DESC) AS rn
  FROM read_files(
    '/Volumes/<catalog>/<schema>/landing/customers/',
    format => 'parquet'
  )
) AS ranked
WHERE ranked.rn = 1;


-- 3. Sales fact: one row per order line, cancelled orders excluded.
--    Stands in for 03_fact_sales.sql (SELECT INTO).
CREATE OR REFRESH MATERIALIZED VIEW fact_sales AS
SELECT
  s.order_id,
  s.order_line_id,
  s.customer_id,
  s.product_id,
  s.order_date,
  s.quantity,
  s.net_amount
FROM stg_orders AS s
INNER JOIN dim_customer AS dc
  ON dc.customer_id = s.customer_id
WHERE s.order_status <> 'CANCELLED';


-- 4. Daily sales summary.
--    Stands in for 04_usp_load_daily_sales.sql (temp table + MERGE). The
--    materialized view recomputes the aggregate on each refresh, so the
--    temp table, MERGE, and run-date parameter are not needed. If you need
--    incremental upserts instead, look at AUTO CDC INTO in the same SQL reference.
CREATE OR REFRESH MATERIALIZED VIEW daily_sales AS
SELECT
  f.order_date,
  dc.customer_region           AS region,
  COUNT(DISTINCT f.order_id)   AS order_count,
  SUM(f.net_amount)            AS total_net_amount
FROM fact_sales AS f
INNER JOIN dim_customer AS dc
  ON dc.customer_id = f.customer_id
GROUP BY f.order_date, dc.customer_region;
