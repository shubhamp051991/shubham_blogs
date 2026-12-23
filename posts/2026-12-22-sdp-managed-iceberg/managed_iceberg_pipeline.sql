-- managed_iceberg_pipeline.sql
--
-- Lakeflow Spark Declarative Pipelines (SQL) example. A managed Iceberg
-- streaming table (orders_raw) with two flows: one from JSON files, one from
-- another streaming table. This mirrors managed_iceberg_pipeline.py.
--
-- Illustrative. Not run against a workspace.
-- Publish the pipeline to Unity Catalog. The workspace needs serverless compute
-- enabled for managed Iceberg tables. Replace the placeholder paths and table
-- names with your own.

-- Bronze table. USING ICEBERG makes it a managed Iceberg table. New managed
-- Iceberg tables in pipelines default to Iceberg v3. CLUSTER BY uses liquid
-- clustering, because partition columns aren't supported on managed Iceberg
-- tables.
CREATE OR REFRESH STREAMING TABLE orders_raw
USING ICEBERG
CLUSTER BY (order_date)
AS SELECT * FROM STREAM read_files('/Volumes/my_catalog/my_schema/landing/orders', format => 'json');

-- Second flow into the same table. CREATE FLOW ... AS INSERT INTO ... BY NAME
-- writes another streaming source into orders_raw. Replace the source table
-- with one you own.
CREATE FLOW orders_us_flow
AS INSERT INTO orders_raw BY NAME
SELECT * FROM stream(my_catalog.my_schema.orders_us);

-- Optional: Iceberg v2 instead of v3. Decide this when the table is created.
-- Downgrades from v3 to v2 aren't supported. Keep the property in the
-- definition so the table stays on v2. Liquid clustering on v2 also requires
-- deletion vectors and row tracking to be off, so check the Iceberg limitations
-- before you add CLUSTER BY.
--
-- CREATE OR REFRESH STREAMING TABLE orders_raw
-- USING ICEBERG
-- TBLPROPERTIES ('delta.enableRowTracking' = 'false')
-- AS SELECT * FROM STREAM read_files('/Volumes/my_catalog/my_schema/landing/orders', format => 'json');
