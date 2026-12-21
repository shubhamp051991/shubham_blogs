# Choosing a real-time engine: Real-Time Mode vs a second streaming engine

Notes on Databricks' guide to real-time processing tools: an evaluation checklist, what the public P99 numbers do and don't show behind the "up to 92% faster than Flink" claim, and an idempotent-sink example for Real-Time Mode.

## LinkedIn post

```text
Running a second streaming engine just for low-latency work means two systems to deploy, secure, and staff. A new guide on real-time data processing tools starts with the question that comes before any benchmark: do you need that second engine at all?

The guide compares tools across five areas: feature flexibility, speed, cost, simplicity, and skills. Specialist engines like Flink are strong on the first two. A separate stack adds cost on the last three.

The numbers:
• On customer feature-computation workloads, Spark Real-Time Mode (RTM) processed events up to 92% faster than Apache Flink.
• In the public benchmark repo, a stream-to-static join (enriching events with a lookup table) ran at 9 ms P99 end to end on RTM vs 95 ms on Flink, at 10,000 events per second, with Flink 1.18 on AWS Managed Flink.
• The comparison pairs RTM's slowest run with Flink's fastest, a conservative setup.
• The repo uses synthetic data, so you can rerun it yourself. Your own workload is still the real test.

How to apply it:
• Key every record and make the write idempotent. The built-in Kafka sink is at-least-once, so after a failure, some records can be written twice.
• Set source retention longer than time-to-detect plus time-to-fix. Checkpoints store read positions, not data, so expired records can't be replayed.
• Alert on P99 latency, not batch duration. In RTM, batch duration mostly sets the checkpoint interval.
• Benchmark your own workload before picking a trigger interval.

Guide: https://www.databricks.com/blog/guide-real-time-data-processing-tools-2027
Benchmarks: https://github.com/databricks-solutions/latency-benchmarks
RTM docs: https://docs.databricks.com/aws/en/structured-streaming/real-time
Full post + benchmark notes: https://github.com/shubhamp051991/shubham_blogs/tree/main/posts/2026-12-19-real-time-processing-tools-guide

How many systems sit between your events and the app that acts on them?

#ApacheSpark #Databricks #StreamingData #DataEngineering
```

## Companion material

1. [`evaluation_checklist.md`](./evaluation_checklist.md): the guide's five evaluation areas, each with its questions (paraphrased from the guide), a fit check for RTM, and a scoring table for "RTM vs a separate engine".

2. [`rtm_idempotent_sink_example.py`](./rtm_idempotent_sink_example.py): a small PySpark Real-Time Mode query from Kafka to Kafka. It uses `outputMode("update")`, a `checkpointLocation`, and `.trigger(realTime="5 minutes")`. The key is `topic:partition:offset`, so a record written twice after a failure has the same key and value. A consumer that keeps one row per key then sees one record. Settings come from environment variables: `KAFKA_BOOTSTRAP_SERVERS`, `INPUT_TOPIC`, `OUTPUT_TOPIC`, `CHECKPOINT_LOCATION`, and optional `RTM_BATCH_DURATION` (default `5 minutes`).

   Status: not executed. The file is syntax-checked only. Its API calls follow the Apache Spark and Databricks RTM docs linked in the script.

   ```bash
   export KAFKA_BOOTSTRAP_SERVERS="<host1:9092>"
   export INPUT_TOPIC="<input-topic>"
   export OUTPUT_TOPIC="<output-topic>"
   export CHECKPOINT_LOCATION="<path/to/checkpoint>"

   spark-submit \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.13:<spark-version> \
     rtm_idempotent_sink_example.py
   ```

   Use the Spark version from your runtime in place of `<spark-version>`. RTM was introduced in Spark 4.1.0. On Databricks, run the file as a Python script task on dedicated compute, or on standard compute (Python only).

3. **Reproduce the benchmark**: see the section below.

### Reproduce the benchmark

The benchmark code and steps are in [databricks-solutions/latency-benchmarks](https://github.com/databricks-solutions/latency-benchmarks). The steps below follow that repo's README.

**Setup**

   - Kafka: create input and output topics. The repo used AWS MSK with 3 brokers, each with 8 cores.
   - Spark: notebook-style Scala scripts for a Databricks cluster, with Real-Time Mode enabled on the cluster. Query A and B: `spark/q1.scala`. Query C: run `utils/static.scala` first, then `spark/q2.scala`. Environment variables: `KAFKA_BOOTSTRAP_SERVERS`, `INPUT_TOPIC`, `OUTPUT_TOPIC`, `CHECKPOINT_LOCATION`, and `STATIC_TABLE_LOCATION` (Query C).
   - Flink: AWS Managed Flink 1.18. Build the jars with `flink-app/package.sh`.

   **Steps**

   ```bash
   # 1. Create new input and output topics (example from the repo README)
   kafka-topics.sh --create --topic input --partitions 40 --bootstrap-server $KAFKA_BOOTSTRAP_SERVERS
   kafka-topics.sh --create --topic output --partitions 40 --bootstrap-server $KAFKA_BOOTSTRAP_SERVERS

   # 2. Configure and start the Flink or Spark application.

   # 3. Start the data generator against the input topic
   cd kafka-data-generator
   sbt assembly    # or: mvn package
   java -jar target/kafka-data-generator.jar \
     $KAFKA_BOOTSTRAP_SERVERS \
     input \
     10000 \
     snappy \
     1200
   ```

   Then:

   4. Run both for 30 minutes.
   5. Stop the data generator.
   6. Stop the streaming application after it drains the remaining records.
   7. Run `utils/query_latency.scala` to compute latency percentiles from the output topic. It drops a 5-minute warmup by default.

   **Published results** (repo README: end-to-end P50 to P99 in ms, 10,000 events per second, warmup excluded; the worst Spark run and the best Flink run are reported)

   | Query | Engine | p50 | p90 | p95 | p99 |
   |---|---|---|---|---|---|
   | A: stateless | Spark RTM | 1 | 1 | 2 | 3 |
   | A: stateless | Flink | 1 | 1 | 2 | 3 |
   | B: stateful aggregation | Spark RTM | 7 | 11 | 11 | 14 |
   | B: stateful aggregation | Flink | 16 | 26 | 32 | 45 |
   | C: stream-static join | Spark RTM | 1 | 1 | 2 | 9 |
   | C: stream-static join | Flink | 32 | 73 | 83 | 95 |

   **Check the trigger before you read Query A and B as RTM.** On the default branch (checked 2026-12-19), `spark/q1.scala` sets `.trigger(Trigger.ProcessingTime(0))`, which is micro-batch. It imports `RealTimeTrigger` but doesn't use it. `spark/q2.scala` (Query C) defaults to `RealTimeTrigger.apply()`. Confirm the trigger in the code you run.

## Sources

- Up to 92% faster than Apache Flink "in benchmarks on customer feature-computation workloads"; P99 feature table (enrichment 9 ms vs 95 ms; aggregation 14 ms vs 45 ms; encoding 3 ms vs 3 ms); "10,000 events per second"; "Flink 1.18 on AWS Managed Flink"; "The worst Real-Time Mode run is compared with the best Flink run"; the five evaluation areas; the at-least-once, source-retention, and P99-alerting practices — https://www.databricks.com/blog/guide-real-time-data-processing-tools-2027
- The same "up to 92% faster than Flink" wording on the product page — https://www.databricks.com/product/data-engineering/spark-real-time-mode
- P99 results, the workload definitions, the synthetic data generator, the 30-minute run, the 5-minute warmup, and the run steps — https://github.com/databricks-solutions/latency-benchmarks
- Trigger syntax `.trigger(realTime="5 minutes")`, `Trigger.RealTime("5 minutes")` in Scala, update output mode only, one Real-Time query per cluster, the built-in Kafka sink being at-least-once, "exactly-once with respect to processing", and possible re-writes after a mid-batch failure — https://apache.github.io/spark/streaming/real-time-mode.html
- Kafka source columns (`key`, `value`, `topic`, `partition`, `offset`, `timestamp`, `timestampType`) and the sink requirements (`value` required; `topic` option) — https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html
- Real-time mode is for operational workloads; batch duration affects checkpoint frequency; benchmark against your target workload before choosing the trigger interval — https://docs.databricks.com/aws/en/structured-streaming/real-time
- Supported compute (dedicated; standard for Python only; not serverless notebooks or jobs for direct queries), sources and sinks, and output mode — https://docs.databricks.com/aws/en/structured-streaming/real-time/reference
- Lakeflow pipelines: Pipeline mode Continuous; `spark.databricks.streaming.realTimeMode.enabled` = `"true"`; `pipelines.trigger` = `"RealTime"` on the update flow — https://docs.databricks.com/aws/en/ldp/real-time
- Repo facts: 2 stars at check time (2026-12-19). Licensed under the Databricks "DB license" in `LICENSE.md`, which is a custom license and not an OSI open-source license — https://github.com/databricks-solutions/latency-benchmarks

## Disclaimer

Personal post, not official Databricks guidance. Benchmark numbers come from the cited sources. The code is illustrative, so run it at your own risk.
