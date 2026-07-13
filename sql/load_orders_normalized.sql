-- README for the JOB-138 PoC — full reference SQL.
-- Both queries run as `psql < sql/load_orders_normalized.sql`.
-- Production uses airflow's PostgresHook + this exact DDL.

-- ══════════════════════════════════════════════════════════
-- 1. UNIFIED SCHEMA
-- ══════════════════════════════════════════════════════════
CREATE TABLE IF NOT EXISTS orders_normalized (
    order_id BIGSERIAL PRIMARY KEY,
    vendor TEXT NOT NULL,
    vendor_order_id TEXT NOT NULL,
    customer_email TEXT,
    total_usd NUMERIC(10, 2),
    currency CHAR(3),
    order_ts TIMESTAMPTZ NOT NULL,
    fulfillment TEXT,
    dedupe_key TEXT UNIQUE NOT NULL,
    raw_payload JSONB,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_normalized_vendor_ts
    ON orders_normalized (vendor, order_ts DESC);

CREATE INDEX IF NOT EXISTS idx_orders_normalized_email
    ON orders_normalized (customer_email);

CREATE INDEX IF NOT EXISTS idx_orders_normalized_dedupe
    ON orders_normalized (dedupe_key);

-- ══════════════════════════════════════════════════════════
-- 2. IDEMPOTENT LOAD: ON CONFLICT DO NOTHING (safe re-runs)
-- ══════════════════════════════════════════════════════════
INSERT INTO orders_normalized
    (vendor, vendor_order_id, customer_email, total_usd, currency,
     order_ts, fulfillment, dedupe_key, raw_payload)
SELECT
    vendor, vendor_order_id, customer_email, total_usd, currency,
    order_ts, fulfillment, dedupe_key, raw_payload::JSONB
FROM (
    -- Replace this VALUES clause with the live output from dags/normalize_to_postgres.py
    SELECT * FROM (VALUES
        ('shopify', '93811', 'cust125@example.com', 374.65, 'USD', '2026-07-13T14:32:13Z',
         'fulfilled', 'ca255b817dce121da59e63df713055ce', '{}'::JSONB),
        -- ... 25 more rows from /tmp/ecom_drops/{shopify,woocommerce,raw_webhook}/*.csv
        ('PLACEHOLDER', '...', '...', NULL, 'USD', NOW(), 'unknown', 'placeholder', '{}'::JSONB)
    ) AS r(vendor, vendor_order_id, customer_email, total_usd, currency,
           order_ts, fulfillment, dedupe_key, raw_payload)
) AS staging
ON CONFLICT (dedupe_key) DO NOTHING;

-- ══════════════════════════════════════════════════════════
-- 3. DQ GATE (hand-rolled for portability; production uses Great Expectations)
-- ══════════════════════════════════════════════════════════
-- After every load, run:
SELECT
    COUNT(*) FILTER (WHERE customer_email IS NULL OR customer_email !~ '@')
        AS rows_bad_email,
    COUNT(*) FILTER (WHERE total_usd < 0)
        AS rows_negative_total,
    COUNT(*) FILTER (WHERE order_ts > NOW())
        AS rows_future_ts,
    COUNT(*) AS total_rows,
    COUNT(*) FILTER (WHERE total_usd IS NULL)
        AS rows_currency_non_usd
FROM orders_normalized
WHERE ingested_at > NOW() - INTERVAL '24 hours';

-- ══════════════════════════════════════════════════════════
-- 4. POWER BI DIRECTQUERY TARGET VIEW
-- ══════════════════════════════════════════════════════════
-- Power BI DirectQuery connects to a dedicated view (not the raw table)
-- so business-side schema can evolve independently.

CREATE OR REPLACE VIEW v_powerbi_orders_daily AS
SELECT
    DATE_TRUNC('day', order_ts AT TIME ZONE 'UTC') AS order_day,
    vendor,
    COUNT(*) AS order_count,
    SUM(total_usd) AS gmv_usd,
    COUNT(*) FILTER (WHERE currency <> 'USD') AS non_usd_count,
    COUNT(*) FILTER (WHERE fulfillment = 'fulfilled') AS fulfilled_count,
    COUNT(*) FILTER (WHERE fulfillment = 'unfulfilled' OR fulfillment = 'pending')
        AS unfulfilled_count,
    COUNT(DISTINCT customer_email) AS unique_customers
FROM orders_normalized
WHERE order_ts > NOW() - INTERVAL '365 days'
GROUP BY 1, 2
ORDER BY 1 DESC, 2;

-- ══════════════════════════════════════════════════════════
-- 5. SAMPLE QUERY: "Top 10 customers by GMV last 30 days"
-- ══════════════════════════════════════════════════════════
SELECT
    customer_email,
    SUM(total_usd) AS gmv_usd,
    COUNT(*) AS orders
FROM orders_normalized
WHERE order_ts > NOW() - INTERVAL '30 days'
GROUP BY customer_email
ORDER BY gmv_usd DESC
LIMIT 10;
