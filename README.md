# shubham_blogs

Write-ups on new Databricks and Apache Spark features. Each post has its own folder with the LinkedIn post text, links to the public sources behind every number, and a small companion example you can run.

## Posts

| Date | Post | Companion code |
|---|---|---|
| 2026-12-22 | [Managed Iceberg tables in Lakeflow Declarative Pipelines (Beta)](posts/2026-12-22-sdp-managed-iceberg/) | SQL and Python pipelines, plus a PyIceberg reader |
| 2026-12-19 | [Choosing a real-time engine: notes on the 2027 real-time processing tools guide](posts/2026-12-19-real-time-processing-tools-guide/) | Evaluation checklist and an idempotent RTM sink example |
| 2026-12-15 | [streaming_batch_id(): per-micro-batch operations in Structured Streaming (GA)](posts/2026-12-15-streaming-batch-id-ga/) | Per-batch dedup in PySpark and SQL |
| 2026-12-10 | [Genie Migrate: T-SQL to Lakeflow Declarative Pipelines](posts/2026-12-10-genie-migrate-tsql-to-sdp/) | Sample T-SQL project to try the migration |

## Folder layout

```
posts/<date>-<slug>/
  README.md   # LinkedIn post, how to run the code, sources
  ...         # companion code
```

## Disclaimer

These are personal posts and not official Databricks guidance. Every benchmark comes from the public source cited in that post. The code is illustrative, so check it against the current docs before using it in production. Beta and Preview features can change.
