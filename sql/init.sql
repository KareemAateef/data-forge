-- ═══════════════════════════════════════════════
--  Database & Tables for Pipeline Output
-- ═══════════════════════════════════════════════

-- Create separate database for pipeline output
CREATE DATABASE pipeline_db;
CREATE USER pipeline WITH PASSWORD 'pipeline';
GRANT ALL PRIVILEGES ON DATABASE pipeline_db TO pipeline;

\c pipeline_db;

-- ─── Daily Sales Summary ────────────────────────
CREATE TABLE IF NOT EXISTS daily_sales_summary (
    id              SERIAL PRIMARY KEY,
    sale_date       DATE NOT NULL,
    category        VARCHAR(100),
    city            VARCHAR(100),
    total_orders    INTEGER,
    total_revenue   DECIMAL(12,2),
    avg_order_value DECIMAL(10,2),
    created_at      TIMESTAMP DEFAULT NOW()
);

-- ─── Top Products ───────────────────────────────
CREATE TABLE IF NOT EXISTS top_products (
    id              SERIAL PRIMARY KEY,
    product_name    VARCHAR(200),
    category        VARCHAR(100),
    total_sold      INTEGER,
    total_revenue   DECIMAL(12,2),
    report_date     DATE NOT NULL,
    created_at      TIMESTAMP DEFAULT NOW()
);

-- ─── Weather Correlation ────────────────────────
CREATE TABLE IF NOT EXISTS weather_sales_correlation (
    id              SERIAL PRIMARY KEY,
    sale_date       DATE NOT NULL,
    temperature     DECIMAL(5,2),
    total_revenue   DECIMAL(12,2),
    total_orders    INTEGER,
    created_at      TIMESTAMP DEFAULT NOW()
);

-- ─── Pipeline Run Log ───────────────────────────
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id              SERIAL PRIMARY KEY,
    run_date        DATE NOT NULL,
    dag_id          VARCHAR(200),
    status          VARCHAR(50),
    records_processed INTEGER,
    duration_seconds  INTEGER,
    created_at      TIMESTAMP DEFAULT NOW()
);

GRANT ALL ON ALL TABLES IN SCHEMA public TO pipeline;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO pipeline;
