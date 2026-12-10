-- sales_mart / 02_dim_customer.sql
-- Customer dimension for the sales mart. Keeps the latest row per customer
-- and rebuilds the table on every run. Illustrative sample for a migration demo.

SET NOCOUNT ON;

IF OBJECT_ID('dbo.dim_customer', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_customer (
        customer_key     INT IDENTITY(1, 1) NOT NULL PRIMARY KEY,
        customer_id      VARCHAR(20)        NOT NULL,
        customer_name    NVARCHAR(200)      NULL,
        customer_region  VARCHAR(50)        NULL,
        segment          VARCHAR(30)        NULL,
        loaded_at        DATETIME2          NOT NULL
    );
END;

TRUNCATE TABLE dbo.dim_customer;

INSERT INTO dbo.dim_customer (customer_id, customer_name, customer_region, segment, loaded_at)
SELECT
    ranked.customer_id,
    ranked.customer_name,
    ranked.region,
    ranked.segment,
    GETDATE()
FROM (
    SELECT
        UPPER(LTRIM(RTRIM(cu.customer_code)))                                          AS customer_id,
        cu.customer_name,
        cu.region,
        cu.segment,
        ROW_NUMBER() OVER (PARTITION BY UPPER(LTRIM(RTRIM(cu.customer_code)))
                           ORDER BY cu.updated_at DESC)                                AS rn
    FROM src.customers AS cu
) AS ranked
WHERE ranked.rn = 1;
