-- Analytical SQL Summary Views (BI Consumption Layer)
-- Directly answers PayPulse's 3 core business questions.

-- Q1: Cash Replacement Speed (annual Cash vs. Digital share by country & source)
CREATE OR REPLACE VIEW vw_cash_vs_digital_share AS
WITH totals AS (
    SELECT
        fp.year,
        dc.iso3_code,
        dc.country_name,
        dc.region,
        fp.source_name,
        CASE WHEN dm.is_digital THEN 'Digital' ELSE 'Cash' END AS payment_type,
        SUM(COALESCE(fp.transaction_volume, 0)) AS total_volume,
        SUM(COALESCE(fp.transaction_value_usd, 0)) AS total_value_usd
    FROM fact_payments fp
    JOIN dim_country dc ON fp.country_key = dc.country_key
    JOIN dim_payment_method dm ON fp.method_key = dm.method_key
    GROUP BY
        fp.year, dc.iso3_code, dc.country_name, dc.region, fp.source_name,
        CASE WHEN dm.is_digital THEN 'Digital' ELSE 'Cash' END
)
SELECT
    year,
    iso3_code,
    country_name,
    region,
    source_name,
    payment_type,
    total_volume,
    total_value_usd,
    ROUND(
        100.0 * total_volume / NULLIF(SUM(total_volume) OVER (PARTITION BY year, iso3_code, source_name), 0),
        2
    ) AS volume_share_pct,
    ROUND(
        100.0 * total_value_usd / NULLIF(SUM(total_value_usd) OVER (PARTITION BY year, iso3_code, source_name), 0),
        2
    ) AS value_share_pct
FROM totals;

-- Q2: Fastest-Growing Channels (YoY % growth by channel group)
CREATE OR REPLACE VIEW vw_channel_growth_yoy AS
WITH channel_annual AS (
    SELECT
        fp.year,
        dc.iso3_code,
        dc.country_name,
        dm.channel_group,
        fp.source_name,
        SUM(COALESCE(fp.transaction_volume, 0)) AS total_volume,
        SUM(COALESCE(fp.transaction_value_usd, 0)) AS total_value_usd
    FROM fact_payments fp
    JOIN dim_country dc ON fp.country_key = dc.country_key
    JOIN dim_payment_method dm ON fp.method_key = dm.method_key
    GROUP BY fp.year, dc.iso3_code, dc.country_name, dm.channel_group, fp.source_name
)
SELECT
    year,
    iso3_code,
    country_name,
    channel_group,
    source_name,
    total_volume,
    total_value_usd,
    LAG(total_volume) OVER (PARTITION BY iso3_code, channel_group, source_name ORDER BY year) AS prev_year_volume,
    ROUND(
        100.0 * (
            total_volume - LAG(total_volume) OVER (PARTITION BY iso3_code, channel_group, source_name ORDER BY year)
        ) / NULLIF(LAG(total_volume) OVER (PARTITION BY iso3_code, channel_group, source_name ORDER BY year), 0),
        2
    ) AS yoy_volume_growth_pct
FROM channel_annual;

-- Q3: Economic Event Shifts (joins payment channel shares with World Bank CPI inflation)
CREATE OR REPLACE VIEW vw_economic_event_shifts AS
SELECT
    fp.year,
    dc.iso3_code,
    dc.country_name,
    dc.region,
    COALESCE(de.event_name, 'Unclassified') AS event_name,
    COALESCE(de.event_category, 'Other') AS event_category,
    dm.channel_group,
    fp.source_name,
    SUM(COALESCE(fp.transaction_volume, 0)) AS total_volume,
    SUM(COALESCE(fp.transaction_value_usd, 0)) AS total_value_usd,
    fci.cpi_inflation_rate,
    fci.gdp_current_usd
FROM fact_payments fp
JOIN dim_country dc ON fp.country_key = dc.country_key
JOIN dim_payment_method dm ON fp.method_key = dm.method_key
LEFT JOIN dim_economic_event de ON fp.event_key = de.event_key
LEFT JOIN fact_country_indicators fci
    ON fci.country_key = fp.country_key
    AND fci.year = fp.year
GROUP BY
    fp.year, dc.iso3_code, dc.country_name, dc.region,
    de.event_name, de.event_category, dm.channel_group, fp.source_name,
    fci.cpi_inflation_rate, fci.gdp_current_usd;
