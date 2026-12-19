# PayPulse — Digital Banking & Payment Trends Warehouse

An automated **Batch ETL Pipeline** and **PostgreSQL Star Schema Data Warehouse** that collects public payment and macroeconomic data, cleans and standardizes it with **PySpark**, orchestrates everything with **Apache Airflow**, and serves **Power BI**.

## Data Sources (2 APIs + 1 CSV)

1. **World Bank Macro API** (REST JSON) — CPI inflation, region, and income group metadata.
2. **ECB / BIS SDMX API** (REST CSV) — Cross-country payment volumes & values by instrument.
3. **U.S. Federal Reserve (FRB Payment Studies)** (CSV) — U.S. payment breakdown placed in `data/seed/`.

## Project Structure

- `config/` — API endpoints (`sources.yaml`) and 4-channel mapping (`channel_mapping.yaml`).
- `dags/` — Airflow DAG (`paypulse_etl_dag.py`).
- `src/` — Ingestion, PySpark cleaning, data quality gates & quarantine, and Postgres warehouse loader.
- `sql/` — Star schema DDL, yearly partitions, analytical views, audit tables, and demo queries (`EXPLAIN` + SCD2).
- `data/` — Local medallion zones (`seed/`, `raw/`, `quarantine/`, `processed/`) — gitignored.
- `powerbi/` — Power BI connection guide and final `.pbix`.
- `docs/` — Project proposal PDF and Draw.io architecture/star schema diagram.

## Quick Start (8 GB RAM Friendly)

1. Copy `.env.example` to `.env`:
   ```powershell
   Copy-Item .env.example .env
   ```
2. *(Recommended on 8 GB RAM)* Limit WSL2 memory by creating `%USERPROFILE%\.wslconfig`:
   ```ini
   [wsl2]
   memory=4GB
   swap=2GB
   ```
3. Start the lean stack (PostgreSQL + Airflow standalone with `LocalExecutor` and PySpark `local[2]`):
   ```powershell
   docker compose up -d --build
   ```
4. Open Airflow UI at `http://localhost:8080` (default login: `admin` / `admin`).
5. Once ETL finishes, stop Airflow before opening Power BI Desktop to free RAM:
   ```powershell
   docker compose stop airflow
   ```
