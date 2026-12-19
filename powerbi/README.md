# Power BI Dashboard — PayPulse

Place your final `.pbix` file in this folder (e.g., `paypulse_dashboard.pbix`).

## Connecting Power BI Desktop to PostgreSQL

1. Start the PostgreSQL container:
   ```powershell
   docker compose up -d postgres
   ```
   *(Tip for 8 GB RAM laptops: stop the Airflow container once ETL finishes so Power BI has more free memory.)*
2. Open **Power BI Desktop** → **Get Data** → **PostgreSQL database**.
3. Enter:
   - **Server:** `localhost:5432`
   - **Database:** `paypulse_dw`
   - **Data Connectivity mode:** `Import` (fastest for 8 GB RAM)
4. Authenticate with **Database** credentials from your `.env` file (`paypulse` / your password).
5. Load the Star Schema tables:
   - `fact_payments`
   - `fact_country_indicators`
   - `dim_country`
   - `dim_date`
   - `dim_payment_method`
   - `dim_economic_event`
   *(Optionally load the prebuilt views: `vw_cash_vs_digital_share`, `vw_channel_growth_yoy`, `vw_economic_event_shifts`.)*

## Core Relationships (Star Schema / Constellation)

- `dim_date[date_key]` **1 : \*** `fact_payments[date_key]`
- `dim_date[date_key]` **1 : \*** `fact_country_indicators[date_key]`
- `dim_country[country_key]` **1 : \*** `fact_payments[country_key]`
- `dim_country[country_key]` **1 : \*** `fact_country_indicators[country_key]`
- `dim_payment_method[method_key]` **1 : \*** `fact_payments[method_key]`
- `dim_economic_event[event_key]` **1 : \*** `fact_payments[event_key]`

> **Double-counting reminder:** Both FRB and BIS/ECB can report U.S. data. Filter by `source_name` (or use `vw_cash_vs_digital_share` / `vw_channel_growth_yoy`) so U.S. totals are never summed twice.
