"""
Real-Time Mode (RTM) example: Kafka -> Kafka with a deterministic key, so that
records written twice after a failure collapse to one row downstream.

Docs:
  https://apache.github.io/spark/streaming/real-time-mode.html
  https://docs.databricks.com/aws/en/structured-streaming/real-time/reference

What this shows:
  - Kafka source and Kafka sink, outputMode("update"), checkpointLocation.
  - The RTM trigger: .trigger(realTime="5 minutes"). The duration sets how often
    progress is checkpointed. It is not a latency target.
  - A deterministic key: topic:partition:offset identifies the source record.
  - A deterministic transformation: the same input always gives the same value.

Why this matters:
  RTM is exactly-once with respect to processing. End-to-end delivery depends on
  the sink. The built-in Kafka sink is at-least-once, so after a mid-batch failure
  Spark can write some records again. A replayed record reads the same offsets, so
  it gets the same key and the same value. A consumer that keeps one row per key
  then ends up with one record, not two.

Settings come from environment variables. Nothing is hardcoded, and this file
contains no credentials. See README.md for the variables and how to run it.

Status: not executed. Syntax-checked only. The API calls follow the RTM docs linked above.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def require_env(name: str) -> str:
    """Return an environment variable's value, or stop with a clear message."""
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Environment variable {name} is not set. See README.md.")
    return value


def main() -> None:
    bootstrap_servers = require_env("KAFKA_BOOTSTRAP_SERVERS")  # for example "<host1:9092>"
    input_topic = require_env("INPUT_TOPIC")
    output_topic = require_env("OUTPUT_TOPIC")
    checkpoint_location = require_env("CHECKPOINT_LOCATION")  # a path the cluster can write to

    # Checkpoint interval for RTM. The Spark docs set the minimum at 5 seconds.
    batch_duration = os.environ.get("RTM_BATCH_DURATION", "5 minutes")

    spark = SparkSession.builder.appName("rtm-idempotent-kafka-sink").getOrCreate()

    # Source: Kafka. Its columns include key, value, topic, partition, offset, timestamp.
    source = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", input_topic)
        .load()
    )

    # Deterministic key. topic:partition:offset names the source record. After a
    # failure, Spark resumes from the last committed offsets, so a replayed record
    # gets the same key. Do not use uuid(), rand() or current_timestamp() here: a
    # new key per attempt turns one record into two rows downstream.
    key = F.concat_ws(
        ":",
        F.col("topic"),
        F.col("partition").cast("string"),
        F.col("offset").cast("string"),
    )

    # Stateless, deterministic transformation. The same input must give the same
    # value, or a replay writes a different record under the same key.
    value = F.to_json(
        F.struct(
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp"),
            F.col("value").cast("string").alias("payload"),
        )
    )

    transformed = source.select(key.alias("key"), value.alias("value"))

    # Sink: Apache Kafka, which the Databricks reference lists as supported. Its
    # AWS MSK entry is source-only on the Structured Streaming RTM reference page,
    # while the Lakeflow RTM page lists MSK for sinks too. Check the current docs
    # for your Kafka service before pointing this at MSK.
    #
    # The docs recommend one Real-Time query per cluster, with enough cores for
    # every task across all stages at once.
    query = (
        transformed.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", output_topic)
        .option("checkpointLocation", checkpoint_location)  # required for a streaming query
        .outputMode("update")  # RTM supports only update mode
        .trigger(realTime=batch_duration)  # Real-Time Mode trigger; the duration is required in Python
        .start()
    )

    query.awaitTermination()


# Downstream (not in this file): keep one row per key.
#   - A compacted Kafka topic keeps the latest record for each key.
#   - Or upsert on the record key in your store. Applying the same record twice
#     leaves the same state as applying it once.


if __name__ == "__main__":
    main()
