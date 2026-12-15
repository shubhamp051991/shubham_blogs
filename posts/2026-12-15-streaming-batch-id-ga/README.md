# streaming_batch_id(): per-micro-batch operations

Per-micro-batch deduplication, aggregation, sorting, and window functions with `streaming_batch_id()` on Databricks, with a LinkedIn post and a small example.

## LinkedIn post

If you've ever reached for foreachBatch just to dedupe one micro-batch, or watched a stateful dropDuplicates keep growing, this one's for you.

streaming_batch_id() is now generally available on Databricks Runtime 19 and above. It returns the current micro-batch ID as a BIGINT. Use it as a key in aggregation, deduplication, sorting, or window functions, and Spark runs that operation statelessly within each micro-batch.

Why it matters:
- No foreachBatch function for per-batch dedup, counts, or top-N. The logic stays in SQL or DataFrame code.
- No cross-batch state. A stateful dropDuplicates keeps state for every key it has seen. Per-batch dedup carries nothing from one micro-batch to the next.
- Window functions and sorts work per batch too. Partition by the batch ID and row_number() restarts for each micro-batch.
- The output is still a streaming query, so you can add streaming operations and sinks after it.

Try it. This dedup pattern comes straight from the docs:

```python
from pyspark.sql.functions import streaming_batch_id
deduped = (
    events
    .withColumn("_batch_id", streaming_batch_id())
    .dropDuplicates(["_batch_id", "user_id", "event_id"])
    .select("user_id", "event_id")
)
```

Limits to know: it isn't supported in real-time mode, it can't be a key for stateful operators, and batch IDs restart at 0 after a checkpoint reset. On serverless, the Python function isn't available, so use the SQL form.

Docs: https://docs.databricks.com/aws/en/structured-streaming/streaming-batch-id
Function reference: https://docs.databricks.com/aws/en/sql/language-manual/functions/streaming_batch_id
GitHub: https://github.com/apache/spark (open-source Spark 4.3 has foreachBatch, not streaming_batch_id, which is Databricks-only)
Full post + runnable code: https://github.com/shubhamp051991/shubham_blogs/tree/main/posts/2026-12-15-streaming-batch-id-ga

Are you still using foreachBatch just to dedupe per batch, or have you moved those to a declarative key?

#Databricks #ApacheSpark #StructuredStreaming #DataEngineering

## Companion code

| File | What it does |
|---|---|
| [`streaming_batch_id_dedup.py`](./streaming_batch_id_dedup.py) | Builds a `rate` source with two derived keys. Runs per-micro-batch dedup in PySpark with `streaming_batch_id()`, then the same dedup as SQL. A comment at the end contrasts it with the `foreachBatch` version. |

### Requirements

- Databricks Runtime 19 or above (per the docs).
- Classic compute for the Python code. The docs say the Python `streaming_batch_id` function is not available on serverless compute, so use the SQL form there.
- No extra packages. The `rate` source is built in and is meant for testing.
- The `CHECKPOINT_LOCATION` environment variable must point to a writable path. Use a placeholder such as `<path/to/checkpoint/dir>`. No credentials are needed.

### How to run

1. Attach a notebook to classic compute running Databricks Runtime 19 or above.
2. In a cell before the script, run `import os; os.environ["CHECKPOINT_LOCATION"] = "<path/to/checkpoint/dir>"`.
3. Paste `streaming_batch_id_dedup.py` into a cell and run it, or run it as a Python script task. Each query runs for 60 seconds with the console sink, then stops.

### Status

Not executed. The file was syntax-checked only. It runs only on Databricks, because open-source Apache Spark 4.3 does not include `streaming_batch_id()`.

## Sources

- Per-micro-batch operations are generally available. The release notes entry "Run per-micro-batch operations with streaming_batch_id() (GA)" is dated December 7, 2026. — https://docs.databricks.com/aws/en/release-notes/product/2026/december
- Syntax in SQL, PySpark, and Scala. Aggregation, deduplication, sort, and window examples. Databricks Runtime 19 and above. Python and Scala functions not available on serverless. Streaming tables in a pipeline need the PREVIEW channel. Limitations. Per-micro-batch, watermark, and stateful deduplication compared. — https://docs.databricks.com/aws/en/structured-streaming/streaming-batch-id
- `streaming_batch_id()` takes no arguments and returns `BIGINT`. Unsupported cases and the `STREAMING_BATCH_ID_NOT_SUPPORTED` error. — https://docs.databricks.com/aws/en/sql/language-manual/functions/streaming_batch_id
- The `rate` source produces `timestamp` and `value` columns and documents the `rowsPerSecond` option. — https://github.com/apache/spark/blob/v4.3.0/docs/streaming/apis-on-dataframes-and-datasets.md
- `foreachBatch` is in open-source PySpark at tag v4.3.0. — https://github.com/apache/spark/blob/v4.3.0/python/pyspark/sql/streaming/readwriter.py
- `streaming_batch_id` does not appear anywhere in the apache/spark source at tag v4.3.0, so it is Databricks-only. — https://github.com/apache/spark/tree/v4.3.0
- GitHub: https://github.com/apache/spark (44,787 stars, checked 2026-12-15). No official Databricks example repo for this feature was found.

## Disclaimer

Personal post, not official Databricks guidance. The code is illustrative and runs at your own risk.
