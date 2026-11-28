# Snowflake Medallion Data Platform

An end-to-end, incremental data platform on **Snowflake** using the **Bronze / Silver / Gold (medallion)** pattern.
It ingests customer, product, order and behavioural-event data (batch files and a **Kafka/Redpanda** stream),
cleans and deduplicates it with **CDC (Streams) + transactional MERGE**, models it for analytics with
**Dynamic Tables**, and publishes an **ML-ready customer feature table** (churn label included).
Data quality is first-class: invalid rows are quarantined, and every run writes check results to an audit table.

> Synthetic data only. The generator deliberately injects duplicates, late updates, replays and malformed rows
> so every cleaning rule has something real to do.

## Architecture

```mermaid
flowchart LR
  G[Data generator<br/>NDJSON] -->|PUT + COPY INTO| B
  G --> K[(Redpanda / Kafka)] -->|micro-batch sink| B
  B[(BRONZE<br/>raw VARIANT)] --> ST{{Streams<br/>CDC}} --> SP[[Validate -> quarantine -> MERGE]] --> S[(SILVER<br/>clean, deduped)]
  SP --> R[(REJECTED_RECORDS)]
  S --> DT[[Dynamic Tables]] --> GD[(GOLD<br/>marts + CUSTOMER_FEATURES)]
  S --> Q[[Quality checks]] --> A[(AUDIT)]
  T((Task graph)) -.-> SP
```

More detail: [`docs/architecture.md`](docs/architecture.md) · Why each choice was made: [`docs/design_decisions.md`](docs/design_decisions.md)

## What it demonstrates

| Capability | Where |
|---|---|
| SQL & data modeling (dims, facts, marts) | `sql/05_gold.sql` |
| Medallion architecture (Bronze/Silver/Gold) | `sql/01`, `03`, `05` |
| Incremental processing / CDC | append-only Streams (`sql/02_streams.sql`) |
| Idempotent upserts, dedup, late-data safety | `MERGE` procedures in `sql/03_silver.sql` |
| Orchestration | task graph with stream-gated trigger (`sql/04_tasks.sql`) |
| Declarative pipelines | Dynamic Tables for Gold |
| Event streaming (Kafka-compatible) | `kafka/` (producer keyed by customer, at-least-once consumer sink) |
| Data quality & observability | quarantine table, `AUDIT.DQ_RESULTS`, `AUDIT.PIPELINE_RUNS` (`sql/06_quality.sql`) |
| AI/ML-ready data | `GOLD.CUSTOMER_FEATURES` (rolling-window features + `CHURN_FLAG`) |
| Engineering hygiene | tests, CI, Makefile, least-privilege role, resource monitor, teardown |

## Quick start

Prerequisites: Python 3.10+, a Snowflake account (the free trial is enough), optionally Docker for the Kafka path.

```bash
# 1. install
make install
cp .env.example .env     # fill in account/user/password, then:  set -a; source .env; set +a

# 2. build all Snowflake objects (warehouse, role, schemas, tables, streams, procedures, tasks, gold, quality)
make deploy

# 3. generate + load the initial history (batch 1)
make data1
make load1
make process             # runs Silver, refreshes Gold, runs quality checks now (instead of waiting for tasks)

# 4. generate + load the incremental delta (batch 2: updates, new rows, replays, dirty rows)
make data2
make load2
make process

# 5. explore results
#    open sql/07_demo_queries.sql in a Snowsight worksheet
```

If a SQL file fails to split when run through `make deploy` (Snowflake Scripting `$$` blocks), run that file
in a Snowsight worksheet instead; the files are numbered in execution order.

### Kafka / Redpanda path (optional)

```bash
make kafka-up                  # single-node Redpanda via Docker
make data2
make kafka-produce             # replay batch-2 events into topic customer.events
make kafka-consume             # micro-batch the topic into data/kafka_batches/*.jsonl
python scripts/load_batch.py --dir data/kafka_batches
make process
```

### Clean up (stops all spend)

```bash
make teardown
```

## Results (fill in from your own run)

| Check | Value |
|---|---|
| Bronze rows (customers / orders / events) | _..._ |
| Silver rows (customers / orders / events) | _..._ |
| Rows quarantined, by reason | _see query 2 in `07_demo_queries.sql`_ |
| DQ checks passing (latest run) | _..._ |
| Customers flagged `CHURN_FLAG` | _..._ |

Add screenshots of the task graph, `AUDIT.V_LATEST_DQ`, and `GOLD.CUSTOMER_FEATURES` to `docs/images/`.

## Repository layout

```
sql/                 numbered scripts, run in order (00 -> 06); 07 = demo queries; 99 = teardown
  utils/             COPY INTO for Bronze, "process now" helper
data_generator/      deterministic synthetic data (batch 1 history, batch 2 CDC delta + dirty rows)
kafka/               Redpanda compose file, producer, consumer sink
scripts/             Snowflake connection helper, SQL runner, batch loader
tests/               pytest tests for the generator (determinism, injected dirt, CDC shape)
docs/                architecture, data model, design decisions
.github/workflows/   CI (pytest)
```

## Testing

```bash
make test
```

## Possible extensions

SCD Type 2 for customers · point-in-time feature snapshots for model training · Snowflake Kafka connector or
Snowpipe Streaming instead of the file sink · dbt-managed Gold models · alerting on `AUDIT.DQ_RESULTS`.
