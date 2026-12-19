-- Safe SCD Type 2 Demo Script (wrapped in BEGIN / ROLLBACK so live data stays clean)
-- Run in psql during presentation to prove historical tracking works!

BEGIN;

-- 1. Show current active row for Cambodia (KHM)
SELECT country_key, iso3_code, country_name, income_group, effective_from, effective_to, is_current
FROM dim_country
WHERE iso3_code = 'KHM'
ORDER BY effective_from;

-- 2. Simulate an income_group upgrade (expire old row + insert new active row)
UPDATE dim_country
SET effective_to = CURRENT_DATE - 1, is_current = FALSE
WHERE iso3_code = 'KHM' AND is_current = TRUE;

INSERT INTO dim_country (iso3_code, country_name, region, income_group, currency_code, effective_from, effective_to, is_current)
SELECT iso3_code, country_name, region, 'Upper middle income', currency_code, CURRENT_DATE, NULL, TRUE
FROM dim_country
WHERE iso3_code = 'KHM' AND effective_to = CURRENT_DATE - 1
LIMIT 1;

-- 3. Show BOTH history row (is_current = false) and new active row (is_current = true)
SELECT country_key, iso3_code, country_name, income_group, effective_from, effective_to, is_current
FROM dim_country
WHERE iso3_code = 'KHM'
ORDER BY effective_from;

ROLLBACK;
