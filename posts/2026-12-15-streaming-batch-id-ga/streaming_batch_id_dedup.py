"""Per-micro-batch deduplication with streaming_batch_id() (Databricks Runtime 19+).

Self-contained demo. The built-in `rate` source emits rows with `timestamp` and
`value` columns. It is a testing source. Two derived keys make duplicates on purpose:
  user_id  = value % 5        -> 5 synthetic users
  event_id = floor(value / 2) -> each event_id appears twice (values 2k and 2k+1)

Requirements
  - Databricks Runtime 19 or above. The Python streaming_batch_id() function is
    not available on serverless compute, so use the SQL form there.
  - CHECKPOINT_LOCATION must point to a writable path. Use a placeholder value;
    never put credentials in this file.

Not executed. This file was syntax-checked only. streaming_batch_id() is a
Databricks function and is not part of open-source Apache Spark 4.3.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import streaming_batch_id

spark = SparkSession.builder.getOrCreate()

# Set in the environment before running. Fails fast if it is missing.
CHECKPOINT_BASE = os.environ["CHECKPOINT_LOCATION"]

# 1) Streaming source. The `rate` source produces `timestamp` and `value` columns.
#    rowsPerSecond is a documented option of the rate source.
events = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", 20)
    .load()
    .select(
        (F.col("value") % 5).alias("user_id"),
        F.floor(F.col("value") / 2).alias("event_id"),
        F.col("timestamp").alias("ts"),
    )
)

# 2) Per-micro-batch dedup in PySpark (the pattern from the docs).
#    streaming_batch_id() is the same for every row of one micro-batch. Putting it
#    in the dedup key removes repeats only inside the current micro-batch. Nothing
#    carries over to the next micro-batch, so a key seen in batch N can appear
#    again in batch N+1. That trade-off is what keeps state from growing.
deduped_py = (
    events
    .withColumn("_batch_id", streaming_batch_id())
    .dropDuplicates(["_batch_id", "user_id", "event_id"])
    .select("user_id", "event_id")
)

# 3) The same dedup in SQL (the docs' SELECT DISTINCT form). The docs query a
#    streaming relation with FROM STREAM(events). Here the streaming DataFrame is
#    registered as a temp view named "events" first.
events.createOrReplaceTempView("events")
deduped_sql = spark.sql("""
    SELECT user_id, event_id
    FROM (
      SELECT DISTINCT streaming_batch_id() AS batch_id, user_id, event_id
      FROM STREAM(events)
    )
""")


# 4) Run one query for 60 seconds with the console sink, then stop it.
#    Each query gets its own checkpoint directory.
def run_for(df, checkpoint_name, seconds=60):
    query = (
        df.writeStream
        .format("console")       # demo sink; replace with your real sink
        .outputMode("append")    # no aggregation here, so append mode
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/{checkpoint_name}")
        .start()
    )
    query.awaitTermination(seconds)
    query.stop()


run_for(deduped_py, "py_dedup")
run_for(deduped_sql, "sql_dedup")

# How this differs from foreachBatch (the older pattern). You would write a
# per-batch function and pass it to foreachBatch, like this:
#
#   def dedup_batch(batch_df, batch_id):
#       batch_df.dropDuplicates(["user_id", "event_id"]).write.mode("append").saveAsTable("<table>")
#
#   events.writeStream.foreachBatch(dedup_batch).start()
#
# foreachBatch passes you a plain DataFrame and a batch_id argument, so the
# per-batch logic and the write both live inside your function. With
# streaming_batch_id() the batch ID is a column in the streaming query. The dedup
# stays a streaming transformation, and you can add more streaming operations or
# a sink after it.
