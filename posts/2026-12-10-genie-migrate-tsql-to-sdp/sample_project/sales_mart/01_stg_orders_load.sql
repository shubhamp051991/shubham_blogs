-- sales_mart / 01_stg_orders_load.sql
-- Staging load for the sales mart. Reloads the last 30 days of order lines
-- from src.orders into stg.orders. Illustrative sample for a migration demo.
-- Assumes the src, stg, and dbo schemas already exist.

SET NOCOUNT ON;

IF OBJECT_ID('stg.orders', 'U') IS NULL
BEGIN
    CREATE TABLE stg.orders (
        order_id        BIGINT        NOT NULL,
        order_line_id   INT           NOT NULL,
        customer_id     VARCHAR(20)   NOT NULL,
        product_id      INT           NOT NULL,
        order_date      DATE          NOT NULL,
        quantity        INT           NOT NULL,
        unit_price      DECIMAL(12,2) NOT NULL,
        discount_pct    DECIMAL(5,2)  NOT NULL,
        net_amount      DECIMAL(14,2) NOT NULL,
        order_status    VARCHAR(20)   NOT NULL,
        loaded_at       DATETIME2     NOT NULL
    );
END;

TRUNCATE TABLE stg.orders;

INSERT INTO stg.orders (
    order_id, order_line_id, customer_id, product_id, order_date,
    quantity, unit_price, discount_pct, net_amount, order_status, loaded_at
)
SELECT
    o.order_id,
    o.order_line_id,
    UPPER(LTRIM(RTRIM(o.customer_code)))                  AS customer_id,
    o.product_id,
    CAST(o.order_ts AS DATE)                              AS order_date,
    ISNULL(o.quantity, 0)                                 AS quantity,
    o.unit_price,
    ISNULL(o.discount_pct, 0)                             AS discount_pct,
    ROUND(ISNULL(o.quantity, 0) * o.unit_price
          * (1 - ISNULL(o.discount_pct, 0) / 100.0), 2)  AS net_amount,
    ISNULL(o.order_status, 'UNKNOWN')                     AS order_status,
    GETDATE()                                             AS loaded_at
FROM src.orders AS o
WHERE o.order_ts >= DATEADD(DAY, -30, CAST(GETDATE() AS DATE));
