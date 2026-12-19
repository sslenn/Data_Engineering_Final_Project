"""PayPulse automated end-to-end Batch ETL Airflow DAG."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)
PROJECT_ROOT = Path("/opt/airflow/project")


def _log_failure_callback(context: dict) -> None:
    """Record failed task metadata into pipeline_runs audit table."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "paypulse_etl_dag"
    task_id = ti.task_id if ti else "unknown"
    exc = context.get("exception")
    logger.error("Task failed: %s.%s — %s", dag_id, task_id, exc)
    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            user=os.getenv("POSTGRES_USER", "paypulse"),
            password=os.getenv("POSTGRES_PASSWORD", "paypulse_dev_password"),
            dbname=os.getenv("POSTGRES_DB", "paypulse_dw"),
        )
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO pipeline_runs (dag_id, run_status, finished_at, notes)
                    VALUES (%s, 'FAILED', CURRENT_TIMESTAMP, %s)
                    """,
                    (dag_id, f"Failed task={task_id}: {exc}"),
                )
        conn.close()
    except Exception as db_exc:  # pragma: no cover
        logger.warning("Could not write failure audit row: %s", db_exc)


def _ingest_worldbank() -> None:
    from src.ingestion.fetch_worldbank import run_worldbank_ingestion

    run_worldbank_ingestion()


def _ingest_bis() -> None:
    from src.ingestion.fetch_bis import run_bis_ingestion

    run_bis_ingestion()


def _ingest_frb() -> None:
    from src.ingestion.load_frb_excel import run_frb_ingestion

    run_frb_ingestion()


def _validate_raw_files() -> None:
    required = [
        PROJECT_ROOT / "data/raw/worldbank/countries.json",
        PROJECT_ROOT / "data/raw/worldbank/cpi_inflation.json",
        PROJECT_ROOT / "data/raw/worldbank/gdp_current_usd.json",
        PROJECT_ROOT / "data/raw/bis/bis_cashless_raw.csv",
        PROJECT_ROOT / "data/raw/bis/bis_fx_raw.csv",
        PROJECT_ROOT / "data/raw/frb/frb_payments_raw.csv",
    ]
    missing = [str(p) for p in required if not p.exists() or p.stat().st_size == 0]
    if missing:
        raise ValueError(f"DQ Gate 1 failed — missing or empty raw files: {missing}")


def _spark_clean_payments() -> None:
    from src.transform.clean_payments import run_clean_payments

    run_clean_payments()


def _spark_clean_macro() -> None:
    from src.transform.clean_macro import run_clean_macro

    run_clean_macro()


def _dq_check_parquet() -> None:
    import pandas as pd

    for name in ("dim_country", "dim_payment_method", "fact_payments", "fact_country_indicators"):
        path = PROJECT_ROOT / "data/processed" / name
        if not path.exists():
            raise ValueError(f"DQ Gate 2 failed — missing Parquet directory: {path}")
        df = pd.read_parquet(path)
        if df.empty:
            raise ValueError(f"DQ Gate 2 failed — empty Parquet dataset: {name}")
        logger.info("DQ Gate 2 passed for %s (%d rows)", name, len(df))


def _load_warehouse() -> None:
    from src.warehouse.load_postgres import run_load_postgres

    run_load_postgres()


def _verify_views() -> None:
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "paypulse"),
        password=os.getenv("POSTGRES_PASSWORD", "paypulse_dev_password"),
        dbname=os.getenv("POSTGRES_DB", "paypulse_dw"),
    )
    try:
        with conn.cursor() as cur:
            for view in (
                "vw_cash_vs_digital_share",
                "vw_channel_growth_yoy",
                "vw_economic_event_shifts",
            ):
                cur.execute(f"SELECT COUNT(*) FROM {view}")
                count = cur.fetchone()[0]
                if count == 0:
                    raise ValueError(f"Analytical view {view} returned 0 rows!")
                logger.info("View %s verified: %d rows", view, count)
    finally:
        conn.close()


default_args = {
    "owner": "paypulse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": _log_failure_callback,
}

with DAG(
    dag_id="paypulse_etl_dag",
    description="Automated PayPulse ETL: 2 APIs + FRB Excel -> PySpark Parquet -> PostgreSQL Star Schema",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@monthly",
    catchup=False,
    tags=["paypulse", "etl", "pyspark", "postgres"],
) as dag:
    with TaskGroup("raw_ingestion") as raw_ingestion:
        t_wb = PythonOperator(task_id="ingest_worldbank_api", python_callable=_ingest_worldbank)
        t_bis = PythonOperator(task_id="ingest_bis_sdmx_api", python_callable=_ingest_bis)
        t_frb = PythonOperator(task_id="ingest_frb_excel", python_callable=_ingest_frb)

    t_val_raw = PythonOperator(task_id="validate_raw_files", python_callable=_validate_raw_files)

    with TaskGroup("spark_transform") as spark_transform:
        t_clean_pay = PythonOperator(task_id="spark_clean_payments", python_callable=_spark_clean_payments)
        t_clean_macro = PythonOperator(task_id="spark_clean_macro", python_callable=_spark_clean_macro)

    t_dq_parquet = PythonOperator(task_id="dq_check_parquet", python_callable=_dq_check_parquet)
    t_load_dw = PythonOperator(task_id="load_warehouse", python_callable=_load_warehouse)
    t_views = PythonOperator(task_id="verify_sql_views", python_callable=_verify_views)

    raw_ingestion >> t_val_raw >> spark_transform >> t_dq_parquet >> t_load_dw >> t_views
