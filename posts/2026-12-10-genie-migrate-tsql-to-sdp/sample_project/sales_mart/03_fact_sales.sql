-- sales_mart / 03_fact_sales.sql
-- Sales fact table: one row per order line, cancelled orders excluded.
-- Illustrative sample for a migration demo.

SET NOCOUNT ON;

IF OBJECT_ID('dbo.fact_sales', 'U') IS NOT NULL
    DROP TABLE dbo.fact_sales;

SELECT
    s.order_id,
    s.order_line_id,
    dc.customer_key,
    s.product_id,
    s.order_date,
    s.quantity,
    s.net_amount,
    GETDATE() AS loaded_at
INTO dbo.fact_sales
FROM stg.orders AS s
INNER JOIN dbo.dim_customer AS dc
    ON dc.customer_id = s.customer_id
WHERE s.order_status <> 'CANCELLED';
