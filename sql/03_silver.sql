-- 03_silver.sql : Silver layer = typed, cleaned, deduplicated current-state tables.
--
-- Pattern for every entity (one stored procedure each):
--   BEGIN TRANSACTION
--     1. INSERT invalid rows from the Bronze stream into SILVER.REJECTED_RECORDS (quarantine)
--     2. MERGE valid rows into the Silver table:
--          - dedup inside the batch (ROW_NUMBER, latest updated_at wins)
--          - only overwrite when the incoming row is not older than the stored row
--     3. INSERT a row into AUDIT.PIPELINE_RUNS
--   COMMIT
-- Inside one explicit transaction the stream offset only advances on COMMIT, so the
-- quarantine insert and the MERGE both see the same set of changes, and a failure rolls
-- back everything (the stream is NOT consumed). Reruns are idempotent.
--
-- Note: VARIANT fields use bracket syntax RAW['field'] because ':' is the bind-variable
-- prefix inside Snowflake Scripting blocks.

USE ROLE MEDALLION_ENGINEER;
USE WAREHOUSE MEDALLION_WH;
USE DATABASE MEDALLION_DB;
USE SCHEMA SILVER;

-- ------------------------------------------------------------------ tables
-- PRIMARY KEY is informational in Snowflake (not enforced); AUDIT.SP_RUN_QUALITY_CHECKS verifies it.

CREATE TABLE IF NOT EXISTS SILVER.CUSTOMERS (
  CUSTOMER_ID      NUMBER        NOT NULL PRIMARY KEY,
  EMAIL            VARCHAR       NOT NULL,
  FIRST_NAME       VARCHAR,
  LAST_NAME        VARCHAR,
  COUNTRY          VARCHAR(2),
  SIGNUP_DATE      DATE,
  MARKETING_OPT_IN BOOLEAN,
  UPDATED_AT       TIMESTAMP_NTZ NOT NULL,
  _LOADED_AT       TIMESTAMP_NTZ,
  _PROCESSED_AT    TIMESTAMP_NTZ DEFAULT SYSDATE()
);

CREATE TABLE IF NOT EXISTS SILVER.PRODUCTS (
  PRODUCT_ID    NUMBER        NOT NULL PRIMARY KEY,
  NAME          VARCHAR,
  CATEGORY      VARCHAR,
  PRICE         NUMBER(10,2)  NOT NULL,
  UPDATED_AT    TIMESTAMP_NTZ NOT NULL,
  _LOADED_AT    TIMESTAMP_NTZ,
  _PROCESSED_AT TIMESTAMP_NTZ DEFAULT SYSDATE()
);

CREATE TABLE IF NOT EXISTS SILVER.ORDERS (
  ORDER_ID      NUMBER        NOT NULL PRIMARY KEY,
  CUSTOMER_ID   NUMBER,
  PRODUCT_ID    NUMBER,
  QUANTITY      NUMBER        NOT NULL,
  UNIT_PRICE    NUMBER(10,2)  NOT NULL,
  STATUS        VARCHAR       NOT NULL,
  ORDER_TS      TIMESTAMP_NTZ NOT NULL,
  UPDATED_AT    TIMESTAMP_NTZ NOT NULL,
  _LOADED_AT    TIMESTAMP_NTZ,
  _PROCESSED_AT TIMESTAMP_NTZ DEFAULT SYSDATE()
);

CREATE TABLE IF NOT EXISTS SILVER.EVENTS (
  EVENT_ID      VARCHAR       NOT NULL PRIMARY KEY,
  CUSTOMER_ID   NUMBER,
  EVENT_TYPE    VARCHAR       NOT NULL,
  PRODUCT_ID    NUMBER,
  EVENT_TS      TIMESTAMP_NTZ NOT NULL,
  SESSION_ID    VARCHAR,
  DEVICE        VARCHAR,
  _LOADED_AT    TIMESTAMP_NTZ,
  _PROCESSED_AT TIMESTAMP_NTZ DEFAULT SYSDATE()
);

-- Quarantine: rows that failed validation, with the reason and original payload
CREATE TABLE IF NOT EXISTS SILVER.REJECTED_RECORDS (
  ENTITY      VARCHAR,
  SOURCE_KEY  VARCHAR,
  REASON      VARCHAR,
  RAW         VARIANT,
  SOURCE_FILE VARCHAR,
  REJECTED_AT TIMESTAMP_NTZ DEFAULT SYSDATE()
);

CREATE TABLE IF NOT EXISTS AUDIT.PIPELINE_RUNS (
  RUN_TS        TIMESTAMP_NTZ DEFAULT SYSDATE(),
  STEP          VARCHAR,
  ROWS_MERGED   NUMBER,
  ROWS_REJECTED NUMBER
);

-- ------------------------------------------------------------------ customers
CREATE OR REPLACE PROCEDURE SILVER.SP_LOAD_CUSTOMERS()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
  rows_merged   NUMBER DEFAULT 0;
  rows_rejected NUMBER DEFAULT 0;
BEGIN
  BEGIN TRANSACTION;

  INSERT INTO SILVER.REJECTED_RECORDS (ENTITY, SOURCE_KEY, REASON, RAW, SOURCE_FILE)
  SELECT 'customers',
         RAW['customer_id']::STRING,
         CASE
           WHEN TRY_TO_NUMBER(RAW['customer_id']::STRING) IS NULL THEN 'null_or_invalid_customer_id'
           WHEN RAW['email']::STRING IS NULL
                OR NOT RLIKE(TRIM(RAW['email']::STRING), '^[^@ ]+@[^@ ]+[.][^@ ]+$') THEN 'invalid_email'
           ELSE 'invalid_updated_at'
         END,
         RAW, SOURCE_FILE
  FROM BRONZE.STRM_RAW_CUSTOMERS
  WHERE TRY_TO_NUMBER(RAW['customer_id']::STRING) IS NULL
     OR RAW['email']::STRING IS NULL
     OR NOT RLIKE(TRIM(RAW['email']::STRING), '^[^@ ]+@[^@ ]+[.][^@ ]+$')
     OR TRY_TO_TIMESTAMP_NTZ(RAW['updated_at']::STRING) IS NULL;
  rows_rejected := SQLROWCOUNT;

  MERGE INTO SILVER.CUSTOMERS t
  USING (
    SELECT *
    FROM (
      SELECT TRY_TO_NUMBER(RAW['customer_id']::STRING)             AS customer_id,
             LOWER(TRIM(RAW['email']::STRING))                     AS email,
             INITCAP(TRIM(RAW['first_name']::STRING))              AS first_name,
             INITCAP(TRIM(RAW['last_name']::STRING))               AS last_name,
             UPPER(TRIM(RAW['country']::STRING))                   AS country,
             TRY_TO_DATE(RAW['signup_date']::STRING)               AS signup_date,
             TRY_TO_BOOLEAN(RAW['marketing_opt_in']::STRING)       AS marketing_opt_in,
             TRY_TO_TIMESTAMP_NTZ(RAW['updated_at']::STRING)       AS updated_at,
             LOADED_AT                                             AS loaded_at
      FROM BRONZE.STRM_RAW_CUSTOMERS
    )
    WHERE customer_id IS NOT NULL
      AND email IS NOT NULL AND RLIKE(email, '^[^@ ]+@[^@ ]+[.][^@ ]+$')
      AND updated_at IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, loaded_at DESC) = 1
  ) s
  ON t.CUSTOMER_ID = s.customer_id
  WHEN MATCHED AND s.updated_at >= t.UPDATED_AT THEN UPDATE SET
    EMAIL = s.email, FIRST_NAME = s.first_name, LAST_NAME = s.last_name, COUNTRY = s.country,
    SIGNUP_DATE = s.signup_date, MARKETING_OPT_IN = s.marketing_opt_in,
    UPDATED_AT = s.updated_at, _LOADED_AT = s.loaded_at, _PROCESSED_AT = SYSDATE()
  WHEN NOT MATCHED THEN INSERT
    (CUSTOMER_ID, EMAIL, FIRST_NAME, LAST_NAME, COUNTRY, SIGNUP_DATE, MARKETING_OPT_IN, UPDATED_AT, _LOADED_AT)
    VALUES (s.customer_id, s.email, s.first_name, s.last_name, s.country, s.signup_date,
            s.marketing_opt_in, s.updated_at, s.loaded_at);
  rows_merged := SQLROWCOUNT;

  INSERT INTO AUDIT.PIPELINE_RUNS (STEP, ROWS_MERGED, ROWS_REJECTED)
  VALUES ('silver.customers', :rows_merged, :rows_rejected);

  COMMIT;
  RETURN 'customers merged=' || rows_merged || ' rejected=' || rows_rejected;
EXCEPTION
  WHEN OTHER THEN
    ROLLBACK;
    RAISE;
END;
$$;

-- ------------------------------------------------------------------ products
CREATE OR REPLACE PROCEDURE SILVER.SP_LOAD_PRODUCTS()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
  rows_merged   NUMBER DEFAULT 0;
  rows_rejected NUMBER DEFAULT 0;
BEGIN
  BEGIN TRANSACTION;

  INSERT INTO SILVER.REJECTED_RECORDS (ENTITY, SOURCE_KEY, REASON, RAW, SOURCE_FILE)
  SELECT 'products',
         RAW['product_id']::STRING,
         CASE
           WHEN TRY_TO_NUMBER(RAW['product_id']::STRING) IS NULL THEN 'null_or_invalid_product_id'
           WHEN TRY_TO_DECIMAL(RAW['price']::STRING, 10, 2) IS NULL
                OR TRY_TO_DECIMAL(RAW['price']::STRING, 10, 2) < 0 THEN 'invalid_price'
           ELSE 'invalid_updated_at'
         END,
         RAW, SOURCE_FILE
  FROM BRONZE.STRM_RAW_PRODUCTS
  WHERE TRY_TO_NUMBER(RAW['product_id']::STRING) IS NULL
     OR TRY_TO_DECIMAL(RAW['price']::STRING, 10, 2) IS NULL
     OR TRY_TO_DECIMAL(RAW['price']::STRING, 10, 2) < 0
     OR TRY_TO_TIMESTAMP_NTZ(RAW['updated_at']::STRING) IS NULL;
  rows_rejected := SQLROWCOUNT;

  MERGE INTO SILVER.PRODUCTS t
  USING (
    SELECT *
    FROM (
      SELECT TRY_TO_NUMBER(RAW['product_id']::STRING)         AS product_id,
             TRIM(RAW['name']::STRING)                        AS name,
             LOWER(TRIM(RAW['category']::STRING))             AS category,
             TRY_TO_DECIMAL(RAW['price']::STRING, 10, 2)      AS price,
             TRY_TO_TIMESTAMP_NTZ(RAW['updated_at']::STRING)  AS updated_at,
             LOADED_AT                                        AS loaded_at
      FROM BRONZE.STRM_RAW_PRODUCTS
    )
    WHERE product_id IS NOT NULL AND price IS NOT NULL AND price >= 0 AND updated_at IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY updated_at DESC, loaded_at DESC) = 1
  ) s
  ON t.PRODUCT_ID = s.product_id
  WHEN MATCHED AND s.updated_at >= t.UPDATED_AT THEN UPDATE SET
    NAME = s.name, CATEGORY = s.category, PRICE = s.price,
    UPDATED_AT = s.updated_at, _LOADED_AT = s.loaded_at, _PROCESSED_AT = SYSDATE()
  WHEN NOT MATCHED THEN INSERT (PRODUCT_ID, NAME, CATEGORY, PRICE, UPDATED_AT, _LOADED_AT)
    VALUES (s.product_id, s.name, s.category, s.price, s.updated_at, s.loaded_at);
  rows_merged := SQLROWCOUNT;

  INSERT INTO AUDIT.PIPELINE_RUNS (STEP, ROWS_MERGED, ROWS_REJECTED)
  VALUES ('silver.products', :rows_merged, :rows_rejected);

  COMMIT;
  RETURN 'products merged=' || rows_merged || ' rejected=' || rows_rejected;
EXCEPTION
  WHEN OTHER THEN
    ROLLBACK;
    RAISE;
END;
$$;

-- ------------------------------------------------------------------ orders
CREATE OR REPLACE PROCEDURE SILVER.SP_LOAD_ORDERS()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
  rows_merged   NUMBER DEFAULT 0;
  rows_rejected NUMBER DEFAULT 0;
BEGIN
  BEGIN TRANSACTION;

  INSERT INTO SILVER.REJECTED_RECORDS (ENTITY, SOURCE_KEY, REASON, RAW, SOURCE_FILE)
  SELECT 'orders',
         RAW['order_id']::STRING,
         CASE
           WHEN TRY_TO_NUMBER(RAW['order_id']::STRING) IS NULL THEN 'null_or_invalid_order_id'
           WHEN COALESCE(TRY_TO_NUMBER(RAW['quantity']::STRING), 0) <= 0 THEN 'invalid_quantity'
           WHEN COALESCE(TRY_TO_DECIMAL(RAW['unit_price']::STRING, 10, 2), -1) < 0 THEN 'invalid_unit_price'
           WHEN UPPER(TRIM(RAW['status']::STRING)) NOT IN ('PLACED','SHIPPED','DELIVERED','CANCELLED','RETURNED')
                OR RAW['status']::STRING IS NULL THEN 'invalid_status'
           WHEN TRY_TO_TIMESTAMP_NTZ(RAW['order_ts']::STRING) IS NULL THEN 'invalid_order_ts'
           ELSE 'invalid_updated_at'
         END,
         RAW, SOURCE_FILE
  FROM BRONZE.STRM_RAW_ORDERS
  WHERE TRY_TO_NUMBER(RAW['order_id']::STRING) IS NULL
     OR COALESCE(TRY_TO_NUMBER(RAW['quantity']::STRING), 0) <= 0
     OR COALESCE(TRY_TO_DECIMAL(RAW['unit_price']::STRING, 10, 2), -1) < 0
     OR RAW['status']::STRING IS NULL
     OR UPPER(TRIM(RAW['status']::STRING)) NOT IN ('PLACED','SHIPPED','DELIVERED','CANCELLED','RETURNED')
     OR TRY_TO_TIMESTAMP_NTZ(RAW['order_ts']::STRING) IS NULL
     OR TRY_TO_TIMESTAMP_NTZ(RAW['updated_at']::STRING) IS NULL;
  rows_rejected := SQLROWCOUNT;

  MERGE INTO SILVER.ORDERS t
  USING (
    SELECT *
    FROM (
      SELECT TRY_TO_NUMBER(RAW['order_id']::STRING)             AS order_id,
             TRY_TO_NUMBER(RAW['customer_id']::STRING)          AS customer_id,
             TRY_TO_NUMBER(RAW['product_id']::STRING)           AS product_id,
             TRY_TO_NUMBER(RAW['quantity']::STRING)             AS quantity,
             TRY_TO_DECIMAL(RAW['unit_price']::STRING, 10, 2)   AS unit_price,
             UPPER(TRIM(RAW['status']::STRING))                 AS status,
             TRY_TO_TIMESTAMP_NTZ(RAW['order_ts']::STRING)      AS order_ts,
             TRY_TO_TIMESTAMP_NTZ(RAW['updated_at']::STRING)    AS updated_at,
             LOADED_AT                                          AS loaded_at
      FROM BRONZE.STRM_RAW_ORDERS
    )
    WHERE order_id IS NOT NULL
      AND quantity > 0 AND unit_price >= 0
      AND status IN ('PLACED','SHIPPED','DELIVERED','CANCELLED','RETURNED')
      AND order_ts IS NOT NULL AND updated_at IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, loaded_at DESC) = 1
  ) s
  ON t.ORDER_ID = s.order_id
  WHEN MATCHED AND s.updated_at >= t.UPDATED_AT THEN UPDATE SET
    CUSTOMER_ID = s.customer_id, PRODUCT_ID = s.product_id, QUANTITY = s.quantity,
    UNIT_PRICE = s.unit_price, STATUS = s.status, ORDER_TS = s.order_ts,
    UPDATED_AT = s.updated_at, _LOADED_AT = s.loaded_at, _PROCESSED_AT = SYSDATE()
  WHEN NOT MATCHED THEN INSERT
    (ORDER_ID, CUSTOMER_ID, PRODUCT_ID, QUANTITY, UNIT_PRICE, STATUS, ORDER_TS, UPDATED_AT, _LOADED_AT)
    VALUES (s.order_id, s.customer_id, s.product_id, s.quantity, s.unit_price, s.status,
            s.order_ts, s.updated_at, s.loaded_at);
  rows_merged := SQLROWCOUNT;

  INSERT INTO AUDIT.PIPELINE_RUNS (STEP, ROWS_MERGED, ROWS_REJECTED)
  VALUES ('silver.orders', :rows_merged, :rows_rejected);

  COMMIT;
  RETURN 'orders merged=' || rows_merged || ' rejected=' || rows_rejected;
EXCEPTION
  WHEN OTHER THEN
    ROLLBACK;
    RAISE;
END;
$$;

-- ------------------------------------------------------------------ events (immutable, insert-only)
CREATE OR REPLACE PROCEDURE SILVER.SP_LOAD_EVENTS()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
  rows_merged   NUMBER DEFAULT 0;
  rows_rejected NUMBER DEFAULT 0;
BEGIN
  BEGIN TRANSACTION;

  INSERT INTO SILVER.REJECTED_RECORDS (ENTITY, SOURCE_KEY, REASON, RAW, SOURCE_FILE)
  SELECT 'events',
         RAW['event_id']::STRING,
         CASE
           WHEN RAW['event_id']::STRING IS NULL THEN 'null_event_id'
           WHEN LOWER(TRIM(RAW['event_type']::STRING)) NOT IN ('page_view','product_view','add_to_cart','purchase')
                OR RAW['event_type']::STRING IS NULL THEN 'invalid_event_type'
           ELSE 'invalid_event_ts'
         END,
         RAW, SOURCE_FILE
  FROM BRONZE.STRM_RAW_EVENTS
  WHERE RAW['event_id']::STRING IS NULL
     OR RAW['event_type']::STRING IS NULL
     OR LOWER(TRIM(RAW['event_type']::STRING)) NOT IN ('page_view','product_view','add_to_cart','purchase')
     OR TRY_TO_TIMESTAMP_NTZ(RAW['event_ts']::STRING) IS NULL;
  rows_rejected := SQLROWCOUNT;

  -- Events are immutable facts: dedup on event_id (first delivery wins) and insert only.
  MERGE INTO SILVER.EVENTS t
  USING (
    SELECT *
    FROM (
      SELECT RAW['event_id']::STRING                            AS event_id,
             TRY_TO_NUMBER(RAW['customer_id']::STRING)          AS customer_id,
             LOWER(TRIM(RAW['event_type']::STRING))             AS event_type,
             TRY_TO_NUMBER(RAW['product_id']::STRING)           AS product_id,
             TRY_TO_TIMESTAMP_NTZ(RAW['event_ts']::STRING)      AS event_ts,
             RAW['session_id']::STRING                          AS session_id,
             LOWER(RAW['device']::STRING)                       AS device,
             LOADED_AT                                          AS loaded_at
      FROM BRONZE.STRM_RAW_EVENTS
    )
    WHERE event_id IS NOT NULL
      AND event_type IN ('page_view','product_view','add_to_cart','purchase')
      AND event_ts IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY loaded_at ASC) = 1
  ) s
  ON t.EVENT_ID = s.event_id
  WHEN NOT MATCHED THEN INSERT
    (EVENT_ID, CUSTOMER_ID, EVENT_TYPE, PRODUCT_ID, EVENT_TS, SESSION_ID, DEVICE, _LOADED_AT)
    VALUES (s.event_id, s.customer_id, s.event_type, s.product_id, s.event_ts, s.session_id, s.device, s.loaded_at);
  rows_merged := SQLROWCOUNT;

  INSERT INTO AUDIT.PIPELINE_RUNS (STEP, ROWS_MERGED, ROWS_REJECTED)
  VALUES ('silver.events', :rows_merged, :rows_rejected);

  COMMIT;
  RETURN 'events merged=' || rows_merged || ' rejected=' || rows_rejected;
EXCEPTION
  WHEN OTHER THEN
    ROLLBACK;
    RAISE;
END;
$$;

-- ------------------------------------------------------------------ convenience: run everything now
CREATE OR REPLACE PROCEDURE SILVER.SP_LOAD_ALL()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
  CALL SILVER.SP_LOAD_CUSTOMERS();
  CALL SILVER.SP_LOAD_PRODUCTS();
  CALL SILVER.SP_LOAD_ORDERS();
  CALL SILVER.SP_LOAD_EVENTS();
  RETURN 'silver load complete';
END;
$$;
