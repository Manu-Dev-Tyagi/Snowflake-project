# Architecture

```mermaid
flowchart LR
  subgraph Sources
    G[Synthetic data generator<br/>NDJSON batches]
    K[(Redpanda / Kafka<br/>customer.events)]
  end
  G -->|PUT + COPY INTO| B
  G -->|producer.py| K -->|consumer_to_files.py<br/>micro-batch files| B

  subgraph Snowflake
    B[(BRONZE<br/>raw VARIANT + lineage)]
    S1{{Streams<br/>append-only CDC}}
    SP[[Stored procedures<br/>validate -> quarantine -> MERGE]]
    S[(SILVER<br/>typed, deduped, current state)]
    R[(REJECTED_RECORDS<br/>quarantine)]
    DT[[Dynamic Tables<br/>declarative, TARGET_LAG]]
    GD[(GOLD<br/>dims, facts, marts,<br/>CUSTOMER_FEATURES)]
    Q[[AUDIT.SP_RUN_QUALITY_CHECKS]]
    A[(AUDIT<br/>PIPELINE_RUNS, DQ_RESULTS)]
    B --> S1 --> SP --> S
    SP --> R
    SP --> A
    S --> DT --> GD
    S --> Q --> A
    GD --> Q
  end

  T((Task graph<br/>T_ROOT, every 5 min,<br/>only if a stream has data)) -.triggers.-> SP
  T -.then.-> Q
  GD --> ML[Feature consumers:<br/>churn model, BI, notebooks]
```

## Layer contracts

| Layer  | Grain | Mutability | What is allowed |
|--------|-------|-----------|-----------------|
| Bronze | one row per received record | append-only | raw VARIANT payload + `SOURCE_FILE`, `SOURCE_ROW_NUMBER`, `LOADED_AT`. No cleaning. |
| Silver | one row per business key (current state) | MERGE (upsert) | type casting, trimming/normalising, validation, dedup, quarantine of bad rows |
| Gold   | business-facing models | rebuilt by Dynamic Tables | joins, aggregates, features. No raw cleaning logic. |
| Audit  | one row per run/check | append-only | run log, DQ history |

## Task graph

```
T_ROOT  (SCHEDULE 5 MINUTE, WHEN any Bronze stream has data)
 |- T_SILVER_CUSTOMERS --.
 |- T_SILVER_PRODUCTS  --+--> T_QUALITY
 |- T_SILVER_ORDERS    --|
 '- T_SILVER_EVENTS    --'
```

## Data model (Gold)

```mermaid
erDiagram
  DIM_CUSTOMER ||--o{ FCT_ORDERS : places
  DIM_PRODUCT  ||--o{ FCT_ORDERS : contains
  DIM_CUSTOMER ||--|| CUSTOMER_FEATURES : "1 row per customer"
  FCT_ORDERS   }o--o{ DAILY_SALES : aggregates
  DIM_CUSTOMER {
    number customer_id PK
    string email
    string country
    date signup_date
  }
  DIM_PRODUCT {
    number product_id PK
    string category
    number current_price
  }
  FCT_ORDERS {
    number order_id PK
    number customer_id FK
    number product_id FK
    number revenue
    boolean is_net_revenue_order
  }
  CUSTOMER_FEATURES {
    number customer_id PK
    number orders_30d
    number revenue_30d
    number days_since_last_order
    number cart_to_purchase_rate_30d
    boolean churn_flag
  }
```
