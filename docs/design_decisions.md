# Design decisions (and the trade-offs behind them)

**1. Bronze stores raw VARIANT, not typed columns.**
Schema drift in the source never breaks ingestion, and any Silver rule can be changed and replayed
from Bronze. Cost: extra storage and parsing work in Silver. Worth it for a landing layer.

**2. Append-only streams on Bronze.**
Bronze is insert-only, so an append-only stream gives exactly the "new rows since last run" I need
and is cheaper than a standard stream. Streams are created with `IF NOT EXISTS` because
`CREATE OR REPLACE` would reset the offset and silently drop unprocessed changes.

**3. Streams + Tasks for Bronze -> Silver, Dynamic Tables for Gold.**
Silver needs imperative control: quarantine invalid rows, MERGE with a staleness guard, write an audit
row, all in one transaction. That is a stored procedure, triggered by a task. Gold is pure
transformation (joins/aggregates), so a Dynamic Table is simpler: declare the query and a `TARGET_LAG`,
no orchestration code. Trade-off: less control over exactly when Gold refreshes.

**4. One explicit transaction per Silver load.**
Within `BEGIN TRANSACTION ... COMMIT` the stream offset only advances on commit. Both the quarantine
insert and the MERGE read the same stream data, and any failure rolls back without consuming the stream.
Result: no lost and no double-processed rows.

**5. Idempotent, order-safe MERGE.**
- Dedup inside the batch: `ROW_NUMBER() OVER (PARTITION BY key ORDER BY updated_at DESC, loaded_at DESC)`.
- `WHEN MATCHED AND s.updated_at >= t.updated_at`: a late-arriving *older* record can never overwrite
  a newer one. Re-running the same batch changes nothing.
- Events are immutable facts, so they use insert-only MERGE (first delivery wins) keyed on `event_id`.

**6. Quarantine instead of drop or fail.**
Bad rows go to `SILVER.REJECTED_RECORDS` with a reason code and the raw payload. The pipeline keeps
flowing, nothing is lost silently, and the reason breakdown is a query (see `07_demo_queries.sql`).

**7. Data quality is data.**
Every check writes a row to `AUDIT.DQ_RESULTS` with a run id and severity, so quality is trendable and
alertable, not a log line. Checks: PK uniqueness (not enforced by Snowflake), domain rules, orphan
foreign keys, Bronze->Silver reconciliation (every Bronze key is in Silver or quarantine), freshness,
Gold row-count sanity.

**8. At-least-once everywhere, correctness via idempotency.**
Kafka consumer commits offsets after the file is durably written; replays are possible. COPY INTO
skips already-loaded files. Silver dedups. The system is correct under duplicates rather than
pretending exactly-once.

**9. Cost controls.**
XSMALL warehouse, 60 s auto-suspend, resource monitor with a suspend trigger, task `WHEN` clause so
the warehouse is not resumed when there is nothing to do, and a teardown script.

## Known limitations / what I would do next
- Silver is SCD Type 1 (current state only). History would need SCD2 on customers.
- Gold features use `SYSDATE()`, so the feature table is a moving "as of now" snapshot. For model
  training you would persist point-in-time snapshots to avoid label leakage.
- Ingestion from Kafka is simulated with a file sink. Production path: Snowflake Kafka connector or
  Snowpipe Streaming.
- No dbt/CI-deployed SQL: scripts are applied by a small runner. Fine at this scale.
