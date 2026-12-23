# managed_iceberg_pipeline.py
#
# Lakeflow Spark Declarative Pipelines (Python) example. A managed Iceberg
# streaming table (orders_raw) fed by two append flows. This mirrors
# managed_iceberg_pipeline.sql.
#
# Illustrative. Not run against a workspace.
# Publish the pipeline to Unity Catalog. Replace the placeholder paths and
# table names with your own.

from pyspark import pipelines as dp

# Placeholder landing path. Replace with a volume path you own.
LANDING_PATH = "/Volumes/my_catalog/my_schema/landing/orders"

# Create the managed Iceberg table. format="iceberg" sets the table format when
# the table is created. cluster_by uses liquid clustering, because managed
# Iceberg tables in pipelines don't support partition columns.
dp.create_streaming_table(
    name="orders_raw",
    format="iceberg",
    cluster_by=["order_date"],
)


# First append flow: JSON files read with Auto Loader.
@dp.append_flow(target="orders_raw")
def orders_landing():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load(LANDING_PATH)
    )


# Second append flow: another streaming source written into the same table.
# Replace the source table with one you own. Several flows can write into one
# managed table.
@dp.append_flow(target="orders_raw")
def orders_us():
    return spark.readStream.table("my_catalog.my_schema.orders_us")


# Iceberg v2 is shown in managed_iceberg_pipeline.sql only. Choose the format
# version when the table is created. Downgrades from v3 to v2 aren't supported.
