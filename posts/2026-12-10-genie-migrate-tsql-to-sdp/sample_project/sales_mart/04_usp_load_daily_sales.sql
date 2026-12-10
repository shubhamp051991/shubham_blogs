-- sales_mart / 04_usp_load_daily_sales.sql
-- Stored procedure that loads one day of sales into dbo.daily_sales.
-- It aggregates fact_sales into a temp table, then MERGEs the result.
-- Assumes dbo.daily_sales already exists. Illustrative sample for a migration demo.

CREATE OR ALTER PROCEDURE dbo.usp_load_daily_sales
    @run_date DATE = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @run_date IS NULL
        SET @run_date = CAST(DATEADD(DAY, -1, GETDATE()) AS DATE);

    IF OBJECT_ID('tempdb..#daily') IS NOT NULL
        DROP TABLE #daily;

    SELECT
        f.order_date,
        dc.customer_region           AS region,
        COUNT(DISTINCT f.order_id)   AS order_count,
        SUM(f.net_amount)            AS total_net_amount
    INTO #daily
    FROM dbo.fact_sales AS f
    INNER JOIN dbo.dim_customer AS dc
        ON dc.customer_key = f.customer_key
    WHERE f.order_date = @run_date
    GROUP BY f.order_date, dc.customer_region;

    MERGE dbo.daily_sales AS tgt
    USING #daily AS src
        ON  tgt.order_date = src.order_date
        AND tgt.region     = src.region
    WHEN MATCHED THEN
        UPDATE SET
            tgt.order_count      = src.order_count,
            tgt.total_net_amount = src.total_net_amount,
            tgt.updated_at       = GETDATE()
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (order_date, region, order_count, total_net_amount, updated_at)
        VALUES (src.order_date, src.region, src.order_count, src.total_net_amount, GETDATE());

    DROP TABLE #daily;
END;
