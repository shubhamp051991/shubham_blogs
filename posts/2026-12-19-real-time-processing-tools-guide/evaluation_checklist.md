# Evaluation checklist: Real-Time Mode vs a separate streaming engine

The five areas and the "ask your team" questions come from Databricks' guide, "The guide to real-time data processing tools in 2027": https://www.databricks.com/blog/guide-real-time-data-processing-tools-2027

The questions below are paraphrased from the guide. The scoring table and the fit check are my own additions.

## Step 1: Do you need a second engine?

The guide suggests asking your team these questions:

1. How many systems sit between an event and the application that acts on it?
2. Is the same business logic implemented twice?
3. Do access controls and lineage cover the real-time path?
4. What does the real-time path cost per month, and how much of that is a second platform?
5. Who is on call for it?

My reading: the fewer systems, copies of the logic, and governance models you need, the less a second engine has to justify itself.

## Step 2: The five evaluation areas

### 1. Feature flexibility

- **Question:** Does the engine support the transformations, sources, sinks, and state sizes your workloads need?
- **Guide's point:** Gaps force workarounds or a second tool.
- **Evidence to gather:** A list of your transformations, sources, sinks, and largest state, checked against the engine's supported list.

### 2. Speed

- **Question:** What latency does it hold at your scale, measured at P99 from source to sink?
- **Guide's point:** Averages hide the slow events that customers and fraud models feel.
- **Evidence to gather:** P99 end-to-end measurements at your production rate. The public benchmark repo is one way to set this up (see the README).

### 3. Cost

- **Question:** What does it cost to run around the clock, including any second platform?
- **Guide's point:** Real-time compute does not idle down.
- **Evidence to gather:** The always-on compute cost at the capacity you need for peak load, plus the cost of any second platform.

### 4. Simplicity

- **Question:** How much development friction, governance work, and integration does it add?
- **Guide's point:** One engine and one governance model beat two.
- **Evidence to gather:** A count of systems on the path, duplicated logic, and whether governance and lineage cover the real-time path.

### 5. Skills

- **Question:** Can your current engineers run it, or does it need a specialist team?
- **Guide's point:** Skills are the slowest cost to fix.
- **Evidence to gather:** An inventory of your team's skills, and whether on-call coverage works for the engine.

## Step 3: Fit check for Real-Time Mode

Before you score RTM, check that your workload fits. These points come from the Databricks and Apache Spark Real-Time Mode docs:

- **Source:** Kafka is supported. Event Hubs (Kafka connector) and AWS MSK are listed as sources, and Kinesis polling needs Databricks Runtime 19 or above. The built-in `rate` source is not supported, and Delta is not supported as a source.
- **Sinks:** Apache Kafka, Event Hubs (Kafka connector), Lakebase and PostgreSQL (Databricks Runtime 18 LTS and above), and arbitrary sinks through `ForeachWriter`. Delta and `foreachBatch` are not supported.
- **Output mode:** `update` only.
- **Compute:** Dedicated compute, or standard compute for Python only. Serverless notebooks and jobs are not supported for direct Structured Streaming RTM queries. Lakeflow pipelines are supported on classic and serverless compute.
- **Operators:** Outer stream-stream joins are not supported. Inner stream-stream joins are supported on Databricks Runtime 18 LTS and above, with extra configuration. `flatMapGroupsWithState` is not supported. A stream-static join needs the static side broadcast.
- **Cores:** Each Kafka partition needs a core, and the query needs enough cores for all of its tasks at once. Run one Real-Time query per cluster.

Reference: https://docs.databricks.com/aws/en/structured-streaming/real-time/reference

## Step 4: Score it

Score each area from 1 to 5, where 5 is the best fit for your team. For cost, 5 means the lowest total cost. Weight each area from 1 (low importance) to 3 (high importance). Multiply each score by its weight and add them up for the total.

| Area | Key question | RTM score (1-5) | Separate engine score (1-5) | Weight (1-3) | Evidence and notes |
|---|---|---|---|---|---|
| Feature flexibility | Supports our transformations, sources, sinks, and state? | | | | |
| Speed | P99 source-to-sink at our scale? | | | | |
| Cost | 24/7 cost, including any second platform? | | | | |
| Simplicity | Friction, governance, and integration? | | | | |
| Skills | Can our team run it and be on call? | | | | |
| **Weighted total** | Sum of (score x weight) | | | | |

Treat the total as a conversation starter, not a decision. A low score in one area that you can't fix (for example, a missing sink you need) can outweigh a high total.
