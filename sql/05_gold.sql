-- 05_gold.sql : Gold layer = business-ready models + ML feature table.
--
-- Built with DYNAMIC TABLES (declarative: define the query + TARGET_LAG, Snowflake maintains it,
-- incrementally where the query allows). Bronze->Silver uses Streams+Tasks because that step needs
-- imperative logic (quarantine, transactional MERGE, audit). Gold is pure transformation, so a
-- declarative model is simpler and has no orchestration code to maintain.

USE ROLE MEDALLION_ENGINEER;
USE WAREHOUSE MEDALLION_WH;
USE DATABASE MEDALLION_DB;
USE SCHEMA GOLD;

-- ------------------------------------------------------------------ dimensions
CREATE OR REPLACE DYNAMIC TABLE GOLD.DIM_CUSTOMER
  TARGET_LAG = '15 minutes' WAREHOUSE = MEDALLION_WH
AS
SELECT CUSTOMER_ID, EMAIL, FIRST_NAME, LAST_NAME, COUNTRY, SIGNUP_DATE, MARKETING_OPT_IN
FROM SILVER.CUSTOMERS;

CREATE OR REPLACE DYNAMIC TABLE GOLD.DIM_PRODUCT
  TARGET_LAG = '15 minutes' WAREHOUSE = MEDALLION_WH
AS
SELECT PRODUCT_ID, NAME, CATEGORY, PRICE AS CURRENT_PRICE
FROM SILVER.PRODUCTS;

-- ------------------------------------------------------------------ facts
CREATE OR REPLACE DYNAMIC TABLE GOLD.FCT_ORDERS
  TARGET_LAG = '15 minutes' WAREHOUSE = MEDALLION_WH
AS
SELECT ORDER_ID,
       CUSTOMER_ID,
       PRODUCT_ID,
       ORDER_TS::DATE                                   AS ORDER_DATE,
       ORDER_TS,
       STATUS,
       QUANTITY,
       UNIT_PRICE,
       QUANTITY * UNIT_PRICE                            AS REVENUE,
       STATUS NOT IN ('CANCELLED', 'RETURNED')          AS IS_NET_REVENUE_ORDER
FROM SILVER.ORDERS;

CREATE OR REPLACE DYNAMIC TABLE GOLD.FCT_DAILY_FUNNEL
  TARGET_LAG = '15 minutes' WAREHOUSE = MEDALLION_WH
AS
SELECT EVENT_TS::DATE                AS EVENT_DATE,
       EVENT_TYPE,
       COUNT(*)                      AS EVENT_COUNT,
       COUNT(DISTINCT CUSTOMER_ID)   AS UNIQUE_CUSTOMERS
FROM SILVER.EVENTS
GROUP BY 1, 2;

-- ------------------------------------------------------------------ analytics mart
CREATE OR REPLACE DYNAMIC TABLE GOLD.DAILY_SALES
  TARGET_LAG = '15 minutes' WAREHOUSE = MEDALLION_WH
AS
SELECT f.ORDER_DATE,
       p.CATEGORY,
       c.COUNTRY,
       COUNT(*)                               AS ORDERS,
       SUM(f.QUANTITY)                        AS UNITS,
       SUM(f.REVENUE)                         AS NET_REVENUE
FROM GOLD.FCT_ORDERS f
JOIN GOLD.DIM_CUSTOMER c ON c.CUSTOMER_ID = f.CUSTOMER_ID
JOIN GOLD.DIM_PRODUCT  p ON p.PRODUCT_ID  = f.PRODUCT_ID
WHERE f.IS_NET_REVENUE_ORDER
GROUP BY 1, 2, 3;

-- ------------------------------------------------------------------ ML-ready feature table
-- One row per customer. Rolling windows are relative to SYSDATE(); because the query uses a
-- non-deterministic function Snowflake may choose FULL refresh for this table (fine at this scale).
-- Use refresh_mode info:  SELECT * FROM TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLES());
CREATE OR REPLACE DYNAMIC TABLE GOLD.CUSTOMER_FEATURES
  TARGET_LAG = '30 minutes' WAREHOUSE = MEDALLION_WH
AS
WITH order_agg AS (
  SELECT CUSTOMER_ID,
         COUNT_IF(IS_NET_REVENUE_ORDER)                                                        AS LIFETIME_ORDERS,
         SUM(IFF(IS_NET_REVENUE_ORDER, REVENUE, 0))                                            AS LIFETIME_REVENUE,
         COUNT_IF(IS_NET_REVENUE_ORDER AND ORDER_TS >= DATEADD('day', -30, SYSDATE()))         AS ORDERS_30D,
         SUM(IFF(IS_NET_REVENUE_ORDER AND ORDER_TS >= DATEADD('day', -30, SYSDATE()), REVENUE, 0)) AS REVENUE_30D,
         COUNT_IF(IS_NET_REVENUE_ORDER AND ORDER_TS >= DATEADD('day', -90, SYSDATE()))         AS ORDERS_90D,
         MAX(IFF(IS_NET_REVENUE_ORDER, ORDER_TS, NULL))                                        AS LAST_ORDER_TS,
         COUNT_IF(STATUS = 'RETURNED')                                                         AS RETURNED_ORDERS
  FROM GOLD.FCT_ORDERS
  GROUP BY CUSTOMER_ID
),
event_agg AS (
  SELECT CUSTOMER_ID,
         COUNT_IF(EVENT_TS >= DATEADD('day', -7, SYSDATE()))                                   AS EVENTS_7D,
         COUNT_IF(EVENT_TYPE = 'product_view' AND EVENT_TS >= DATEADD('day', -30, SYSDATE()))  AS PRODUCT_VIEWS_30D,
         COUNT_IF(EVENT_TYPE = 'add_to_cart'  AND EVENT_TS >= DATEADD('day', -30, SYSDATE()))  AS CART_ADDS_30D,
         COUNT_IF(EVENT_TYPE = 'purchase'     AND EVENT_TS >= DATEADD('day', -30, SYSDATE()))  AS PURCHASES_30D,
         COUNT(DISTINCT IFF(EVENT_TS >= DATEADD('day', -30, SYSDATE()), SESSION_ID, NULL))     AS SESSIONS_30D,
         MAX(EVENT_TS)                                                                         AS LAST_EVENT_TS
  FROM SILVER.EVENTS
  GROUP BY CUSTOMER_ID
),
joined AS (
  SELECT c.CUSTOMER_ID,
         c.COUNTRY,
         c.MARKETING_OPT_IN,
         DATEDIFF('day', c.SIGNUP_DATE, SYSDATE())          AS TENURE_DAYS,
         COALESCE(o.LIFETIME_ORDERS, 0)                     AS LIFETIME_ORDERS,
         COALESCE(o.LIFETIME_REVENUE, 0)                    AS LIFETIME_REVENUE,
         COALESCE(o.ORDERS_30D, 0)                          AS ORDERS_30D,
         COALESCE(o.REVENUE_30D, 0)                         AS REVENUE_30D,
         COALESCE(o.ORDERS_90D, 0)                          AS ORDERS_90D,
         COALESCE(o.RETURNED_ORDERS, 0)                     AS RETURNED_ORDERS,
         o.LAST_ORDER_TS,
         DATEDIFF('day', o.LAST_ORDER_TS, SYSDATE())        AS DAYS_SINCE_LAST_ORDER,
         COALESCE(e.EVENTS_7D, 0)                           AS EVENTS_7D,
         COALESCE(e.PRODUCT_VIEWS_30D, 0)                   AS PRODUCT_VIEWS_30D,
         COALESCE(e.CART_ADDS_30D, 0)                       AS CART_ADDS_30D,
         COALESCE(e.PURCHASES_30D, 0)                       AS PURCHASES_30D,
         COALESCE(e.SESSIONS_30D, 0)                        AS SESSIONS_30D,
         e.LAST_EVENT_TS
  FROM GOLD.DIM_CUSTOMER c
  LEFT JOIN order_agg o ON o.CUSTOMER_ID = c.CUSTOMER_ID
  LEFT JOIN event_agg e ON e.CUSTOMER_ID = c.CUSTOMER_ID
)
SELECT j.*,
       j.REVENUE_30D / NULLIF(j.ORDERS_30D, 0)              AS AVG_ORDER_VALUE_30D,
       j.PURCHASES_30D / NULLIF(j.CART_ADDS_30D, 0)         AS CART_TO_PURCHASE_RATE_30D,
       -- label for churn modelling: has bought before but nothing in the last 60 days
       (j.LIFETIME_ORDERS > 0 AND j.DAYS_SINCE_LAST_ORDER > 60) AS CHURN_FLAG,
       SYSDATE()                                            AS FEATURES_AS_OF
FROM joined j;
