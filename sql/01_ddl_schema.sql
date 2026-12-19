-- PayPulse Data Warehouse — Constellation / Star Schema DDL
-- Two fact tables sharing conformed dimensions (dim_date, dim_country):
--   1. fact_payments            (FRB + ECB/BIS transaction volume, value & share)
--   2. fact_country_indicators  (World Bank macro CPI inflation & GDP)

-- ============================================================
-- DIMENSIONS
-- ============================================================

CREATE TABLE IF NOT EXISTS dim_date (
    date_key            INT PRIMARY KEY,          -- YYYYMMDD (e.g. 20240101 for Annual)
    full_date           DATE NOT NULL,
    year                INT NOT NULL,
    quarter             INT NOT NULL,
    month               INT NOT NULL,
    period_granularity  VARCHAR(20) NOT NULL      -- Annual | Quarterly | Monthly
);

CREATE TABLE IF NOT EXISTS dim_country (
    country_key     SERIAL PRIMARY KEY,
    iso3_code       CHAR(3) NOT NULL,
    country_name    VARCHAR(100) NOT NULL,
    region          VARCHAR(60),
    income_group    VARCHAR(40),
    currency_code   CHAR(3),
    effective_from  DATE NOT NULL DEFAULT CURRENT_DATE,
    effective_to    DATE,
    is_current      BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE INDEX IF NOT EXISTS idx_dim_country_iso3_current
    ON dim_country (iso3_code, is_current);

CREATE TABLE IF NOT EXISTS dim_payment_method (
    method_key       SERIAL PRIMARY KEY,
    raw_method_code  VARCHAR(64) NOT NULL UNIQUE,
    method_name      VARCHAR(100) NOT NULL,
    channel_group    VARCHAR(30) NOT NULL CHECK (
        channel_group IN ('Cash', 'Card', 'Electronic Transfer', 'Mobile')
    ),
    is_digital       BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_economic_event (
    event_key       SERIAL PRIMARY KEY,
    event_name      VARCHAR(120) NOT NULL UNIQUE,
    event_category  VARCHAR(50) NOT NULL,         -- Pandemic | Inflation | Normal
    start_date      DATE NOT NULL,
    end_date        DATE NOT NULL,
    region_scope    VARCHAR(60) NOT NULL DEFAULT 'Global'
);

-- Seed core economic events for Q3 analysis
INSERT INTO dim_economic_event (event_name, event_category, start_date, end_date, region_scope)
VALUES
    ('Pre-COVID Baseline', 'Baseline', '2015-01-01', '2019-12-31', 'Global'),
    ('COVID-19 Pandemic', 'Pandemic', '2020-01-01', '2021-12-31', 'Global'),
    ('Post-COVID Inflation Spike', 'Inflation', '2022-01-01', '2023-12-31', 'Global'),
    ('Post-Spike Normalization', 'Normalization', '2024-01-01', '2025-12-31', 'Global')
ON CONFLICT (event_name) DO NOTHING;

-- ============================================================
-- FACT TABLES
-- ============================================================

-- Partitioned by year for partition pruning demos (EXPLAIN)
CREATE TABLE IF NOT EXISTS fact_payments (
    payment_fact_id       BIGSERIAL,
    date_key              INT NOT NULL REFERENCES dim_date(date_key),
    country_key           INT NOT NULL REFERENCES dim_country(country_key),
    method_key            INT NOT NULL REFERENCES dim_payment_method(method_key),
    event_key             INT REFERENCES dim_economic_event(event_key),
    year                  INT NOT NULL,
    transaction_volume    NUMERIC(18, 2),
    transaction_value_usd NUMERIC(18, 2),
    channel_share_pct     NUMERIC(6, 3),
    source_name           VARCHAR(40) NOT NULL,
    loaded_at             TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (payment_fact_id, year),
    UNIQUE (date_key, country_key, method_key, source_name, year)
) PARTITION BY RANGE (year);

-- Dedicated fact table for World Bank country-year macro indicators
CREATE TABLE IF NOT EXISTS fact_country_indicators (
    indicator_fact_id     BIGSERIAL PRIMARY KEY,
    date_key              INT NOT NULL REFERENCES dim_date(date_key),
    country_key           INT NOT NULL REFERENCES dim_country(country_key),
    year                  INT NOT NULL,
    cpi_inflation_rate    NUMERIC(8, 4),
    gdp_current_usd       NUMERIC(20, 2),
    source_name           VARCHAR(40) NOT NULL DEFAULT 'WORLDBANK',
    loaded_at             TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (date_key, country_key, source_name)
);
