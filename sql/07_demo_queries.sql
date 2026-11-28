-- 07_demo_queries.sql : queries to explore results and to screenshot for the README.

USE ROLE MEDALLION_ENGINEER;
USE WAREHOUSE MEDALLION_WH;
USE DATABASE MEDALLION_DB;

-- 1. Layer row counts
SELECT 'bronze.raw_customers' AS tbl, COUNT(*) AS n FROM BRONZE.RAW_CUSTOMERS UNION ALL
SELECT 'silver.customers',            COUNT(*)      FROM SILVER.CUSTOMERS     UNION ALL
SELECT 'bronze.raw_orders',           COUNT(*)      FROM BRONZE.RAW_ORDERS    UNION ALL
SELECT 'silver.orders',               COUNT(*)      FROM SILVER.ORDERS        UNION ALL
SELECT 'bronze.raw_events',           COUNT(*)      FROM BRONZE.RAW_EVENTS    UNION ALL
SELECT 'silver.events',               COUNT(*)      FROM SILVER.EVENTS        UNION ALL
SELECT 'silver.rejected_records',     COUNT(*)      FROM SILVER.REJECTED_RECORDS;

-- 2. Why were rows rejected?
SELECT ENTITY, REASON, COUNT(*) AS n FROM SILVER.REJECTED_RECORDS GROUP BY 1, 2 ORDER BY 1, 3 DESC;

-- 3. Pipeline run history (one row per step per run)
SELECT * FROM AUDIT.PIPELINE_RUNS ORDER BY RUN_TS DESC LIMIT 20;

-- 4. Latest data-quality results
SELECT * FROM AUDIT.V_LATEST_DQ ORDER BY SEVERITY, CHECK_NAME;

-- 5. CDC proof: customers whose attributes changed in batch 2 (Silver holds the latest version)
SELECT CUSTOMER_ID, EMAIL, COUNTRY, UPDATED_AT FROM SILVER.CUSTOMERS
WHERE EMAIL LIKE '%+u@%' ORDER BY UPDATED_AT DESC LIMIT 10;

-- 6. Gold: revenue by country and category
SELECT COUNTRY, CATEGORY, SUM(NET_REVENUE) AS NET_REVENUE
FROM GOLD.DAILY_SALES GROUP BY 1, 2 ORDER BY NET_REVENUE DESC LIMIT 15;

-- 7. Gold: funnel conversion by day
SELECT EVENT_DATE,
       MAX(IFF(EVENT_TYPE = 'product_view', EVENT_COUNT, 0)) AS VIEWS,
       MAX(IFF(EVENT_TYPE = 'add_to_cart',  EVENT_COUNT, 0)) AS CART_ADDS,
       MAX(IFF(EVENT_TYPE = 'purchase',     EVENT_COUNT, 0)) AS PURCHASES
FROM GOLD.FCT_DAILY_FUNNEL GROUP BY 1 ORDER BY 1 DESC LIMIT 14;

-- 8. ML-ready features: highest-value customers flagged as churned
SELECT CUSTOMER_ID, LIFETIME_ORDERS, LIFETIME_REVENUE, DAYS_SINCE_LAST_ORDER, CART_TO_PURCHASE_RATE_30D, CHURN_FLAG
FROM GOLD.CUSTOMER_FEATURES
WHERE CHURN_FLAG ORDER BY LIFETIME_REVENUE DESC LIMIT 10;

-- 9. Churn rate overall
SELECT COUNT_IF(CHURN_FLAG) / NULLIF(COUNT_IF(LIFETIME_ORDERS > 0), 0) AS CHURN_RATE_AMONG_BUYERS
FROM GOLD.CUSTOMER_FEATURES;

-- 10. Time Travel: Silver orders as they were 10 minutes ago (shows rollback/debug ability)
-- SELECT COUNT(*) FROM SILVER.ORDERS AT (OFFSET => -60*10);
