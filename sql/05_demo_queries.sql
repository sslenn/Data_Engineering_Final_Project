-- PayPulse Grading / Demo Queries
-- Use these to prove underlying Data Engineering concepts during your presentation.

-- 1. Partition Pruning Proof (shows PostgreSQL scans ONLY fact_payments_2022)
EXPLAIN (ANALYZE, COSTS)
SELECT year, source_name, SUM(transaction_volume) AS total_volume
FROM fact_payments
WHERE year = 2022
GROUP BY year, source_name;

-- 2. Inspect Active Partitions & Row Counts
SELECT
    tableoid::regclass AS partition_name,
    COUNT(*) AS row_count
FROM fact_payments
GROUP BY 1
ORDER BY 1;

-- 3. SCD Type 2 History Check (show expired + current rows for any changed country)
SELECT
    iso3_code,
    country_name,
    income_group,
    effective_from,
    effective_to,
    is_current
FROM dim_country
ORDER BY iso3_code, effective_from;

-- 4. Data Quality Audit Log Summary
SELECT
    stage_name,
    source_name,
    check_name,
    rows_checked,
    rows_passed,
    rows_rejected,
    status,
    checked_at
FROM dq_audit_log
ORDER BY checked_at DESC
LIMIT 20;

-- 5. Preview the 3 BI Analytical Views
SELECT * FROM vw_cash_vs_digital_share LIMIT 10;
SELECT * FROM vw_channel_growth_yoy LIMIT 10;
SELECT * FROM vw_economic_event_shifts LIMIT 10;
