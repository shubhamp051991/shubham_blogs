# Genie Migrate: T-SQL to Lakeflow Spark Declarative Pipelines

A LinkedIn post and a sample T-SQL project for trying Genie Migrate's folder-to-pipeline flow on Databricks.

## LinkedIn post

Stored procedure migrations have a way of eating a quarter.

If you've ever inherited a folder of SQL Server or Azure Synapse scripts and been told to "just move it to Databricks," you know the pattern. Converting the SQL is the easy part. The slow part is everything around it: wiring the scripts into a pipeline, deciding where tables land, and figuring out run order.

Genie Migrate on Databricks now handles that too. It converts T-SQL from SQL Server and Azure Synapse into Lakeflow Spark Declarative Pipelines. You sort your files into folders, and each folder becomes one pipeline that you own and run.

Why it matters:
- Folders map to pipelines. Each group is one pipeline you own.
- You pick the catalog and schema for each group.
- Converted files keep "-- TODO: manual review required" comments, so you know exactly what to check.
- Every group gets a dry run. Nothing runs and no data gets written until you run the pipeline.
- Custom skills also apply during conversion.

How to try it:
1. Ask a workspace admin to turn on "Migration Projects Experimental Features" on the Previews page.
2. Create a migration project and choose the Lakeflow pipelines target.
3. Add your files. Each folder becomes a group.
4. Pick a catalog and schema for each group, then convert.
5. Review the TODOs, then run the pipeline.

Heads up: this is Beta, and the Lakeflow option only shows up in some workspaces.

Docs: https://docs.databricks.com/aws/en/migration/genie-migrate/convert
Lakebridge, Databricks Labs' migration toolkit, also runs Genie Migrate from the CLI. That path writes SQL or PySpark files rather than pipelines: https://github.com/databrickslabs/lakebridge
Full post + sample project: https://github.com/shubhamp051991/shubham_blogs/tree/main/posts/2026-12-10-genie-migrate-tsql-to-sdp

Have you tried an AI-assisted migration on real stored procedures yet? What was the hardest part to convert?

#Databricks #DataEngineering #DataMigration #SQLServer

## Companion code

The companion is a sample input project you can upload to Genie Migrate, plus a hand-written reference pipeline for comparison. The reference is not Genie Migrate output. All sample code is illustrative, and none of it has been run against a workspace.

### Files

| Path | What it is for |
|---|---|
| `sample_project/sales_mart/01_stg_orders_load.sql` | Staging load. Reloads the last 30 days of order lines from `src.orders` into `stg.orders` (`TRUNCATE`, `ISNULL`, `GETDATE()`). |
| `sample_project/sales_mart/02_dim_customer.sql` | Customer dimension. `IDENTITY` surrogate key, and `ROW_NUMBER()` to keep the latest row per customer. |
| `sample_project/sales_mart/03_fact_sales.sql` | Sales fact. `SELECT ... INTO`, joined to the dimension, with cancelled orders excluded. |
| `sample_project/sales_mart/04_usp_load_daily_sales.sql` | Stored procedure. Aggregates into a `#temp` table, then `MERGE`s into `dbo.daily_sales`. |
| `reference_sdp/sales_mart_pipeline.sql` | HAND-WRITTEN REFERENCE, NOT GENIE MIGRATE OUTPUT. An illustrative Lakeflow SQL pipeline for the same group, using `CREATE OR REFRESH STREAMING TABLE` and `CREATE OR REFRESH MATERIALIZED VIEW`. Syntax was checked against the Lakeflow pipeline SQL reference linked in the file header. |

`sample_project/sales_mart/` is the upload unit. It is one folder, so Genie Migrate treats it as one group. Don't upload `reference_sdp/`.

### How to use it in Genie Migrate

These steps follow the [Genie Migrate convert docs](https://docs.databricks.com/aws/en/migration/genie-migrate/convert).

1. A workspace admin opens the **Previews** page and turns on **Migration Projects Experimental Features**. Without this setting, the Files tab doesn't show groups.
2. Create a migration project and select **Lakeflow pipelines** (Beta) as the target. This target is available in some workspaces only.
3. Open the **Files** tab and add the `sample_project/sales_mart` folder. It becomes one group named `sales_mart`. Files in **Unassigned** don't convert.
4. Click **Select catalog and schema** on the group's row. The destination applies when the pipeline is first created.
5. Click **Convert this group**. Genie Code deploys subagents that convert the files, check syntax and semantic intent, and revise until the checks pass.
6. Click **Open pipeline** and review the SQL files for `-- TODO: manual review required` comments. Converted files are in `<destination>/<group>-<id>/transformations/`.
7. Genie Migrate runs a dry run of the group automatically. Nothing runs and no data is written.
8. After you resolve the TODOs, run the pipeline.

The sample deliberately uses `IDENTITY`, `MERGE`, and a temp table, which are the kinds of constructs a manual review pass is meant to catch. The exact output for this sample hasn't been produced or checked.

### Optional: Lakebridge CLI

Lakebridge can run the same conversion from the command line. The flags below match the Lakebridge Genie Migrate transpiler docs and the v0.17.0 release notes. This path writes `.sql` files to `--output-folder`. It doesn't create a pipeline and doesn't use the folder-to-group flow.

```bash
databricks labs lakebridge transpile --genie-migrate true \
  --input-source ./sample_project/sales_mart \
  --output-folder ./converted \
  --source-dialect mssql \
  --target-technology SPARKSQL
```

You need Lakebridge installed and authenticated to a workspace first. See the [Lakebridge README](https://github.com/databrickslabs/lakebridge). This command has not been run.

## Sources

- [Genie Migrate convert docs](https://docs.databricks.com/aws/en/migration/genie-migrate/convert): Supported sources are T-SQL (SQL Server and Azure Synapse dedicated SQL pools). The Lakeflow pipelines target is Beta and appears in some workspaces only. Redshift and Informatica PowerCenter are also supported.
- Same page: One pipeline per group that you own. A folder becomes a group. You choose a catalog and schema per group. Converted files include `-- TODO: manual review required` comments. Every group gets a dry run before any run. Turn on "Migration Projects Experimental Features" on the Previews page.
- Same page: Genie Code subagents check syntax and semantic intent, and revise until the checks pass.
- [GA announcement](https://www.databricks.com/blog/genie-migrate-for-lakehouse-generally-available), dated November 12, 2026: all seven sources are GA. The post cites "correctly converting more than 90% of source files in benchmarks." This is a product-wide figure, and it measures file-level conversion to ANSI SQL or PySpark, not pipeline output.
- [Lakebridge v0.17.0 release](https://github.com/databrickslabs/lakebridge/releases/tag/v0.17.0): Adds `transpile --genie-migrate true`, with SPARKSQL and PYSPARK outputs, not pipelines.
- [Lakebridge Genie Migrate transpiler docs](https://github.com/databrickslabs/lakebridge/blob/main/docs/lakebridge/docs/transpile/genie_migrate.mdx).
- [Lakebridge GitHub repo](https://github.com/databrickslabs/lakebridge): 168 stars and latest release v0.17.0, as checked on December 10, 2026.

## Disclaimer

This is a personal post, not official Databricks guidance. The samples are illustrative, so run them at your own risk.
