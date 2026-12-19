"""Idempotent PostgreSQL warehouse loader with SCD Type 2 for dim_country."""

from __future__ import annotations

import json
import logging
import os
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

logger = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"


def _get_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "paypulse"),
        password=os.getenv("POSTGRES_PASSWORD", "paypulse_dev_password"),
        dbname=os.getenv("POSTGRES_DB", "paypulse_dw"),
    )


def _load_dim_date(cur, years: set[int]) -> int:
    rows = []
    for yr in sorted(years):
        date_key = yr * 10000 + 101
        rows.append((date_key, date(yr, 1, 1), yr, 1, 1, "Annual"))
    execute_values(
        cur,
        """
        INSERT INTO dim_date (date_key, full_date, year, quarter, month, period_granularity)
        VALUES %s
        ON CONFLICT (date_key) DO NOTHING
        """,
        rows,
    )
    return len(rows)


def _upsert_dim_country_scd2(cur, df: pd.DataFrame) -> dict[str, int]:
    """Apply SCD Type 2 tracking on (country_name, region, income_group, currency_code)."""
    today = date.today()
    yesterday = today - timedelta(days=1)

    for rec in df.to_dict(orient="records"):
        iso3 = str(rec["iso3_code"]).strip().upper()
        name = str(rec["country_name"]).strip()
        region = str(rec["region"]).strip() if pd.notna(rec["region"]) else None
        income = str(rec["income_group"]).strip() if pd.notna(rec["income_group"]) else None
        currency = str(rec["currency_code"]).strip() if pd.notna(rec["currency_code"]) else None

        cur.execute(
            """
            SELECT country_key, country_name, region, income_group, currency_code
            FROM dim_country
            WHERE iso3_code = %s AND is_current = TRUE
            """,
            (iso3,),
        )
        existing = cur.fetchone()
        if existing is None:
            cur.execute(
                """
                INSERT INTO dim_country (
                    iso3_code, country_name, region, income_group, currency_code,
                    effective_from, effective_to, is_current
                )
                VALUES (%s, %s, %s, %s, %s, %s, NULL, TRUE)
                """,
                (iso3, name, region, income, currency, date(2015, 1, 1)),
            )
        else:
            old_key, old_name, old_region, old_income, old_currency = existing
            if (old_name, old_region, old_income, old_currency) != (name, region, income, currency):
                cur.execute(
                    """
                    UPDATE dim_country
                    SET effective_to = %s, is_current = FALSE
                    WHERE country_key = %s
                    """,
                    (yesterday, old_key),
                )
                cur.execute(
                    """
                    INSERT INTO dim_country (
                        iso3_code, country_name, region, income_group, currency_code,
                        effective_from, effective_to, is_current
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, NULL, TRUE)
                    """,
                    (iso3, name, region, income, currency, today),
                )
                logger.info("SCD2: rotated dim_country row for %s", iso3)

    cur.execute("SELECT iso3_code, country_key FROM dim_country WHERE is_current = TRUE")
    return {str(k).strip().upper(): v for k, v in cur.fetchall()}


def _upsert_dim_payment_method(cur, df: pd.DataFrame) -> dict[str, int]:
    rows = [
        (
            str(r["raw_method_code"]).strip(),
            str(r["method_name"]).strip(),
            str(r["channel_group"]).strip(),
            bool(r["is_digital"]),
        )
        for r in df.to_dict(orient="records")
    ]
    execute_values(
        cur,
        """
        INSERT INTO dim_payment_method (raw_method_code, method_name, channel_group, is_digital)
        VALUES %s
        ON CONFLICT (raw_method_code) DO UPDATE SET
            method_name = EXCLUDED.method_name,
            channel_group = EXCLUDED.channel_group,
            is_digital = EXCLUDED.is_digital
        """,
        rows,
    )
    cur.execute("SELECT raw_method_code, method_key FROM dim_payment_method")
    return {str(k).strip(): v for k, v in cur.fetchall()}


def _load_event_lookup(cur) -> list[tuple[int, int, int]]:
    cur.execute(
        """
        SELECT event_key, EXTRACT(YEAR FROM start_date)::INT, EXTRACT(YEAR FROM end_date)::INT
        FROM dim_economic_event
        """
    )
    return [(k, int(s), int(e)) for k, s, e in cur.fetchall()]


def _match_event(year: int, events: list[tuple[int, int, int]]) -> int | None:
    for event_key, start_y, end_y in events:
        if start_y <= year <= end_y:
            return event_key
    return None


def _clean_num(val: Any) -> float | None:
    if val is None or pd.isna(val):
        return None
    return float(val)


def _load_audit_json(cur) -> int:
    audit_path = PROCESSED_DIR / "stage2_dq_audit.json"
    if not audit_path.exists():
        return 0
    records = json.loads(audit_path.read_text(encoding="utf-8"))
    rows = [
        (
            r["stage_name"],
            r["source_name"],
            r["check_name"],
            int(r["rows_checked"]),
            int(r["rows_passed"]),
            int(r["rows_rejected"]),
            r["status"],
            r.get("details", ""),
        )
        for r in records
    ]
    execute_values(
        cur,
        """
        INSERT INTO dq_audit_log (
            stage_name, source_name, check_name,
            rows_checked, rows_passed, rows_rejected, status, details
        )
        VALUES %s
        """,
        rows,
    )
    return len(rows)


def run_load_postgres() -> dict[str, int]:
    """Load all Stage 2 Parquet tables into PostgreSQL star schema idempotently."""
    df_country = pd.read_parquet(PROCESSED_DIR / "dim_country")
    df_method = pd.read_parquet(PROCESSED_DIR / "dim_payment_method")
    df_payments = pd.read_parquet(PROCESSED_DIR / "fact_payments")
    df_indicators = pd.read_parquet(PROCESSED_DIR / "fact_country_indicators")

    all_years = set(df_payments["year"].dropna().astype(int).tolist()) | set(
        df_indicators["year"].dropna().astype(int).tolist()
    )

    conn = _get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                # Track pipeline run in audit table
                cur.execute(
                    """
                    INSERT INTO pipeline_runs (dag_id, run_status, notes)
                    VALUES ('paypulse_etl_dag', 'RUNNING', 'Loading Stage 2 Parquet into Postgres')
                    RETURNING run_id
                    """
                )
                run_id = cur.fetchone()[0]

                dates_loaded = _load_dim_date(cur, all_years)
                country_map = _upsert_dim_country_scd2(cur, df_country)
                method_map = _upsert_dim_payment_method(cur, df_method)
                events = _load_event_lookup(cur)

                # Load fact_payments (year-partitioned, idempotent upsert)
                payment_rows = []
                for r in df_payments.to_dict(orient="records"):
                    iso3 = str(r["iso3_code"]).strip().upper()
                    raw_code = str(r["raw_method_code"]).strip()
                    if iso3 not in country_map or raw_code not in method_map:
                        continue
                    yr = int(r["year"])
                    payment_rows.append(
                        (
                            int(r["date_key"]),
                            country_map[iso3],
                            method_map[raw_code],
                            _match_event(yr, events),
                            yr,
                            _clean_num(r["transaction_volume"]),
                            _clean_num(r["transaction_value_usd"]),
                            _clean_num(r["channel_share_pct"]),
                            str(r["source_name"]).strip(),
                        )
                    )
                execute_values(
                    cur,
                    """
                    INSERT INTO fact_payments (
                        date_key, country_key, method_key, event_key, year,
                        transaction_volume, transaction_value_usd, channel_share_pct, source_name
                    )
                    VALUES %s
                    ON CONFLICT (date_key, country_key, method_key, source_name, year) DO UPDATE SET
                        event_key = EXCLUDED.event_key,
                        transaction_volume = EXCLUDED.transaction_volume,
                        transaction_value_usd = EXCLUDED.transaction_value_usd,
                        channel_share_pct = EXCLUDED.channel_share_pct,
                        loaded_at = CURRENT_TIMESTAMP
                    """,
                    payment_rows,
                )

                # Load fact_country_indicators (World Bank CPI & GDP, idempotent upsert)
                ind_rows = []
                for r in df_indicators.to_dict(orient="records"):
                    iso3 = str(r["iso3_code"]).strip().upper()
                    if iso3 not in country_map:
                        continue
                    ind_rows.append(
                        (
                            int(r["date_key"]),
                            country_map[iso3],
                            int(r["year"]),
                            _clean_num(r["cpi_inflation_rate"]),
                            _clean_num(r["gdp_current_usd"]),
                            str(r["source_name"]).strip(),
                        )
                    )
                execute_values(
                    cur,
                    """
                    INSERT INTO fact_country_indicators (
                        date_key, country_key, year,
                        cpi_inflation_rate, gdp_current_usd, source_name
                    )
                    VALUES %s
                    ON CONFLICT (date_key, country_key, source_name) DO UPDATE SET
                        cpi_inflation_rate = EXCLUDED.cpi_inflation_rate,
                        gdp_current_usd = EXCLUDED.gdp_current_usd,
                        loaded_at = CURRENT_TIMESTAMP
                    """,
                    ind_rows,
                )

                audit_loaded = _load_audit_json(cur)

                cur.execute(
                    """
                    UPDATE pipeline_runs
                    SET run_status = 'SUCCESS',
                        finished_at = CURRENT_TIMESTAMP,
                        notes = %s
                    WHERE run_id = %s
                    """,
                    (
                        f"Loaded {len(payment_rows)} fact_payments, {len(ind_rows)} fact_country_indicators",
                        run_id,
                    ),
                )

                summary = {
                    "dim_date": dates_loaded,
                    "dim_country": len(country_map),
                    "dim_payment_method": len(method_map),
                    "fact_payments": len(payment_rows),
                    "fact_country_indicators": len(ind_rows),
                    "dq_audit_rows_inserted": audit_loaded,
                }
                logger.info("Warehouse load complete: %s", summary)
                return summary
    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    print(run_load_postgres())
