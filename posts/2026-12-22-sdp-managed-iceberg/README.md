# Managed Iceberg tables in Lakeflow Spark Declarative Pipelines

Build a managed Iceberg streaming table with two flows in a Lakeflow pipeline, then read the same table from PyIceberg through the Unity Catalog Iceberg REST Catalog.

## LinkedIn post

```text
If a pipeline writes a table that an Iceberg-based engine also needs, it's easy to end up maintaining two copies of the same data: the pipeline's table, and an Iceberg copy for the other engine. I looked at whether one copy is enough.

Managed Iceberg tables in Lakeflow Spark Declarative Pipelines (SDP) are now in Beta. You declare the table with USING ICEBERG in SQL or format="iceberg" in Python, and the pipeline writes to it like a streaming table. External Iceberg engines read and write the same table through the Unity Catalog Iceberg REST Catalog, without a separate data copy.

Why it matters:
- One copy of the data. Engines such as Apache Spark, Flink, or Trino access the table through the REST Catalog API.
- In pipelines, new managed Iceberg tables default to Iceberg v3. For v2, set delta.enableRowTracking to false when you create the table. Downgrades from v3 to v2 aren't supported.
- Liquid clustering replaces partition columns. Use CLUSTER BY in SQL or cluster_by in Python.
- Multiple flows can write into one managed table.

SQL from the docs:
CREATE OR REFRESH STREAMING TABLE orders_raw
USING ICEBERG
CLUSTER BY (order_date)
AS SELECT * FROM STREAM read_files('/Volumes/main/sales/landing/orders', format => 'json');

Limits: managed Iceberg tables in pipelines are Beta, Iceberg materialized views are Public Preview, and AUTO CDC, REPLACE WHERE, and REPLACE USING flows aren't supported.

Docs: https://docs.databricks.com/aws/en/ldp/managed-iceberg
Iceberg REST Catalog: https://docs.databricks.com/aws/en/external-access/iceberg
GitHub (Apache Iceberg): https://github.com/apache/iceberg
Full post + runnable code: https://github.com/shubhamp051991/shubham_blogs/tree/main/posts/2026-12-22-sdp-managed-iceberg

Which engine reads your pipeline output today, and would you rather read it as Iceberg directly?

#Databricks #ApacheIceberg #ApacheSpark #DataEngineering #Lakeflow
```

## Companion code

| File | What it does |
|---|---|
| `managed_iceberg_pipeline.sql` | SQL pipeline source. Creates the managed Iceberg streaming table `orders_raw` with `USING ICEBERG` and `CLUSTER BY`, adds a second flow with `CREATE FLOW ... AS INSERT INTO ... BY NAME`, and includes a commented Iceberg v2 variant. |
| `managed_iceberg_pipeline.py` | Python equivalent. Creates `orders_raw` with `dp.create_streaming_table(format="iceberg")` and feeds it from two `@dp.append_flow` functions. |
| `read_from_external_engine.py` | PyIceberg reader. Loads the table through the Unity Catalog Iceberg REST Catalog, with the token read from an environment variable, and scans it into an Arrow table. |

### Requirements

- A workspace with Unity Catalog and serverless compute enabled. Managed Iceberg tables need both.
- Databricks Runtime 16.4 LTS or above, per the Iceberg overview. The Iceberg v3 page lists Databricks Runtime 18 LTS or above for v3 features, and new managed Iceberg tables in pipelines default to v3. Check the runtime your pipeline uses.
- A pipeline that publishes to Unity Catalog. Predictive optimization is recommended.
- For the reader: `pip install "pyiceberg[pyarrow]"`, a personal access token, and EXTERNAL USE SCHEMA on the schema that holds the table.
- The code was written from the docs and has not been run against a workspace.

### How to run

1. Create a Lakeflow Spark Declarative Pipelines pipeline with SQL or Python source, and publish it to a catalog and schema you own.
2. In the pipeline file, replace `my_catalog.my_schema`, the volume path `/Volumes/my_catalog/my_schema/landing/orders`, and the second flow's source table `my_catalog.my_schema.orders_us`. The source table must exist.
3. Start an update. In Catalog Explorer, `orders_raw` should show Type Managed and Data source Iceberg.
4. Export a token in your shell with `export DATABRICKS_TOKEN=<your token>`. In `read_from_external_engine.py`, replace `<workspace-url>`, `<uc-catalog-name>`, and `<schema>`, then run `python read_from_external_engine.py`.
5. Keep tokens out of files and version control.

## Sources

- https://docs.databricks.com/aws/en/ldp/managed-iceberg: Managed Iceberg tables in pipelines are Beta. Declaration with USING ICEBERG (SQL) and format="iceberg" (Python), the create_streaming_table and append_flow pattern, the v3 default and the v2 setting through delta.enableRowTracking, and the limits on partition columns, AUTO CDC, REPLACE WHERE, and REPLACE USING. Managed Iceberg materialized views are in Public Preview.
- https://docs.databricks.com/aws/en/iceberg: Requirements (Unity Catalog, Databricks Runtime 16.4 LTS or above, serverless compute for managed tables) and access through the Iceberg REST Catalog API.
- https://docs.databricks.com/aws/en/iceberg/iceberg-v3: Iceberg v3 features and the Databricks Runtime 18 LTS requirement for them.
- https://docs.databricks.com/aws/en/external-access/iceberg: REST Catalog endpoint, EXTERNAL USE SCHEMA, personal access token or OAuth, and the PyIceberg configuration with uri, warehouse, and token.
- https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-create-flow: CREATE FLOW ... AS INSERT INTO ... BY NAME syntax.
- https://docs.databricks.com/aws/en/release-notes/product/2026/november: Managed Iceberg tables are in Beta, dated November 30, 2026.
- https://py.iceberg.apache.org/configuration/: PyIceberg REST catalog properties. The catalog type defaults to rest.
- https://py.iceberg.apache.org/api/: table.scan() and to_arrow().
- https://github.com/apache/iceberg: Apache Iceberg project repository.

## Disclaimer

Personal post, not official Databricks guidance. The code is illustrative and runs at your own risk.
