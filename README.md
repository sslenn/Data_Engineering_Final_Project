# PayPulse — Digital Banking & Payment Trends Warehouse

An automated **Batch ETL Pipeline** and **PostgreSQL Star / Constellation Schema Data Warehouse** that collects public payment and macroeconomic data (**2 live APIs + 1 official Excel release**), cleans and standardizes it with **PySpark**, orchestrates everything with **Apache Airflow**, and powers **Power BI**.

## Report and slides

| Deliverable | Link |
| :--- | :--- |
| **Presentation slides** (8 slides, speaker notes included) | [PayPulse-Presentation.pptx]([./PayPulse-Presentation.pptx](https://docs.google.com/presentation/d/1QjHjUso6txE0FhXf_vSTmcOT44rnb3aJ/edit?usp=sharing&ouid=109025293486350846967&rtpof=true&sd=true)) *(replace with Google Slides link once uploaded)* |
| **Speaker scripts** (7 slides, 1 slide per speaker + Q&A cheat sheet) | [PayPulse-Speaker-Scripts.pptx]([./PayPulse-Speaker-Scripts.pptx](https://docs.google.cohttps)) *(replace with Google Slides link once uploaded)* |
| **Architecture diagram** (Draw.io — System Architecture, Star Schema, Airflow DAG) | [docs/paypulse-architecture.drawio](./docs/paypulse-architecture.drawio) |
| **Project proposal** (PDF) | [docs/PayPulse-Proposal (2).pdf](./docs/PayPulse-Proposal%20(2).pdf) |

## Verified Data Sources

1. **World Bank Macro API** (`downloadformat=csv` bulk API + JSON country metadata) — **13** countries, **143** CPI inflation & GDP rows (`2015–2025`).
2. **BIS CPMI SDMX API (`WS_CPMI_CASHLESS` + `WS_XRU`)** — **6,830** raw payment series rows filtered to non-overlapping top-level totals + **132** annual USD FX rates (`2015–2025`).
3. **U.S. Federal Reserve Payments Study (FRPS)** (`data/seed/FRPS_CY2024_IDR_data.xlsx`, July 2026 release) — **40** tidy U.S. rows (`2015, 2018, 2021, 2024`).

## Project Structure

- `config/` — API endpoints (`sources.yaml`) and 4-channel mapping (`channel_mapping.yaml`).
- `dags/` — Airflow DAG (`paypulse_etl_dag.py`) with retries, DQ gates, and `on_failure_callback`.
- `src/ingestion/` — `http_client.py`, `fetch_worldbank.py`, `fetch_bis.py`, `load_frb_excel.py`.
- `src/transform/` — `spark_session.py` (`local[2]`, `1g` cap), `clean_payments.py`, `clean_macro.py`.
- `src/quality/` — `dq_checks.py` (JSONL quarantine writer + DQ audit records).
- `src/warehouse/` — `load_postgres.py` (idempotent upserts + SCD Type 2 for `dim_country`).
- `sql/` — Star/constellation schema DDL, yearly partitions (`2015`–`2026`), analytical views (Q1–Q3), audit tables, `05_demo_queries.sql`, and `06_scd2_demo.sql`.
- `data/` — Local medallion zones (`seed/`, `raw/`, `quarantine/`, `processed/`) — raw/processed gitignored.
- `powerbi/` — Step-by-step Power BI connection guide, relationships, DAX measures & visual layout.
- `docs/` — Proposal PDF and Draw.io architecture diagram.

## Quick Start (8 GB RAM Friendly)

1. Create local `.env`:
   ```powershell
   Copy-Item .env.example .env
   ```
2. *(Recommended on 8 GB RAM)* Cap WSL2 memory in `%USERPROFILE%\.wslconfig`:
   ```ini
   [wsl2]
   memory=4GB
   swap=2GB
   ```
3. Start PostgreSQL (and build Airflow+PySpark image):
   ```powershell
   docker compose up -d --wait postgres
   docker compose build airflow
   ```
4. Run Airflow UI when you want to trigger/inspect the DAG (`http://localhost:8080`, `admin` / `admin`):
   ```powershell
   docker compose up -d airflow
   ```
5. Stop Airflow before opening Power BI Desktop to keep RAM free:
   ```powershell
   docker compose stop airflow
   ```

## Grading / Demo Verification

Run the demo queries against the live warehouse:
```powershell
docker compose exec -T postgres psql -U paypulse -d paypulse_dw -f /docker-entrypoint-initdb.d/01_ddl_schema.sql # (auto-run on first boot)
Get-Content sql\05_demo_queries.sql | docker compose exec -T postgres psql -U paypulse -d paypulse_dw
Get-Content sql\06_scd2_demo.sql | docker compose exec -T postgres psql -U paypulse -d paypulse_dw
```

Verified highlights:
- `fact_payments`: **630 rows** across year partitions (`fact_payments_2015` … `fact_payments_2024`).
- `EXPLAIN ANALYZE` on `WHERE year = 2022` scans **only `fact_payments_2022`** (`0.189 ms`).
- Re-running `load_postgres.py` twice keeps exact row counts unchanged (idempotent).
- Analytical views: `vw_cash_vs_digital_share` (**208** rows), `vw_channel_growth_yoy` (**372** rows), `vw_economic_event_shifts` (**372** rows).
