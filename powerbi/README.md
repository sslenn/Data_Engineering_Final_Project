# Power BI Dashboard Guide — PayPulse

Place your final `.pbix` file in this folder (e.g., `paypulse_dashboard.pbix`).

---

## 1. Connect Power BI Desktop to PostgreSQL

1. Make sure only PostgreSQL is running (saves RAM on 8 GB laptops):
   ```powershell
   docker compose stop airflow
   docker compose up -d postgres
   ```
2. In **Power BI Desktop** → **Get Data** → **PostgreSQL database**:
   - **Server:** `localhost:5432`
   - **Database:** `paypulse_dw`
   - **Data Connectivity mode:** **Import** (fastest & lowest memory)
3. Choose **Database** authentication with credentials from your `.env` (`paypulse` / your password).
4. Load these tables (and optionally the 3 views):
   - **Dimensions:** `dim_date`, `dim_country`, `dim_payment_method`, `dim_economic_event`
   - **Facts:** `fact_payments`, `fact_country_indicators`
   - **Optional Views:** `vw_cash_vs_digital_share`, `vw_channel_growth_yoy`, `vw_economic_event_shifts`

*(Tip: If Power BI asks for the Npgsql driver and you prefer not to install it, you can load the pre-exported CSVs from `data/processed/bi_exports/` via **Get Data → Text/CSV**.)*

---

## 2. Star / Constellation Schema Relationships

Set all relationships as **Single** cross-filter direction, **Many-to-One (`*:1`)**:

- `fact_payments[date_key]` → `dim_date[date_key]`
- `fact_payments[country_key]` → `dim_country[country_key]`
- `fact_payments[method_key]` → `dim_payment_method[method_key]`
- `fact_payments[event_key]` → `dim_economic_event[event_key]`
- `fact_country_indicators[date_key]` → `dim_date[date_key]`
- `fact_country_indicators[country_key]` → `dim_country[country_key]`

> **Double-counting reminder:** Both `FRB` and `BIS` report U.S. data. Always add a **`source_name` slicer** (default `BIS` for cross-country comparison, or `FRB` for deep U.S. study breakdown).

---

## 3. Ready-to-Use DAX Measures

Create a blank table called `_Measures` and add these measures:

```dax
Total Volume = SUM(fact_payments[transaction_volume])

Total Value USD = SUM(fact_payments[transaction_value_usd])

Cash Volume =
CALCULATE(
    [Total Volume],
    dim_payment_method[is_digital] = FALSE()
)

Digital Volume =
CALCULATE(
    [Total Volume],
    dim_payment_method[is_digital] = TRUE()
)

Digital Share % =
DIVIDE([Digital Volume], [Total Volume], 0)

Cash Share % =
DIVIDE([Cash Volume], [Total Volume], 0)

Prev Year Volume =
CALCULATE(
    [Total Volume],
    FILTER(
        ALL(dim_date),
        dim_date[year] = MAX(dim_date[year]) - 1
    )
)

YoY Volume Growth % =
DIVIDE([Total Volume] - [Prev Year Volume], [Prev Year Volume], BLANK())

Avg CPI Inflation % =
AVERAGE(fact_country_indicators[cpi_inflation_rate])
```

Format `Digital Share %`, `Cash Share %`, and `YoY Volume Growth %` as **Percentage (0.0%)**.

---

## 4. Recommended Dashboard Layout (3 Pages)

1. **Page 1 — Q1: Cash vs. Digital Share**

   - **KPI Cards:** `Total Volume`, `Total Value USD`, `Digital Share %`, `Cash Share %`
   - **100% Stacked Column / Area Chart:** `dim_date[year]` vs. `Total Volume` (legend: `dim_payment_method[is_digital]`)
   - **Table / Bar Chart:** `dim_country[country_name]` vs. `Digital Share %`
   - **Slicers:** `fact_payments[source_name]`, `dim_country[region]`, `dim_date[year]`
2. **Page 2 — Q2: Fastest-Growing Channels**

   - **Line Chart:** `dim_date[year]` vs. `YoY Volume Growth %` (legend: `dim_payment_method[channel_group]`)
   - **Clustered Bar Chart:** `dim_payment_method[channel_group]` vs. `Total Volume` & `Total Value USD`
   - **Matrix:** `dim_country[country_name]` × `dim_payment_method[channel_group]` showing `YoY Volume Growth %`
3. **Page 3 — Q3: Economic Event Shifts & Inflation**

   - **Combo Chart (Line + Clustered Column):** `dim_date[year]` — columns: `Digital Share %`, line: `Avg CPI Inflation %`
   - **Grouped Column Chart:** `dim_economic_event[event_name]` vs. `Total Volume` (legend: `dim_payment_method[channel_group]`)
   - **Slicer:** `dim_country[country_name]` (try `USA`, `DEU`, `FRA`, `JPN`, `GBR`)
