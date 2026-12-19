"""PySpark job: clean World Bank country metadata, CPI inflation & GDP -> Parquet."""

from __future__ import annotations

import json
import logging
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

from src.quality.dq_checks import (
    build_audit_record,
    save_audit_records,
    write_quarantine_df,
)
from src.transform.spark_session import get_spark_session

logger = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_WB_DIR = PROJECT_ROOT / "data" / "raw" / "worldbank"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"

ISO3_CURRENCY = {
    "USA": "USD",
    "DEU": "EUR",
    "FRA": "EUR",
    "ITA": "EUR",
    "ESP": "EUR",
    "NLD": "EUR",
    "GBR": "GBP",
    "JPN": "JPY",
    "KOR": "KRW",
    "AUS": "AUD",
    "CAN": "CAD",
    "SGP": "SGD",
    "KHM": "KHR",
}


def run_clean_macro() -> dict[str, int]:
    """Clean World Bank JSON snapshots into dim_country & fact_country_indicators Parquet."""
    spark = get_spark_session("PayPulse-CleanMacro")
    try:
        # 1. Countries -> dim_country
        raw_countries = json.loads((RAW_WB_DIR / "countries.json").read_text(encoding="utf-8"))
        country_rows = [
            {
                "iso3_code": str(c.get("id", "")).strip().upper(),
                "country_name": str(c.get("name", "")).strip(),
                "region": (c.get("region") or {}).get("value", "Unknown"),
                "income_group": (c.get("incomeLevel") or {}).get("value", "Unknown"),
                "currency_code": ISO3_CURRENCY.get(str(c.get("id", "")).strip().upper(), "USD"),
            }
            for c in raw_countries
        ]
        dim_country = (
            spark.createDataFrame(country_rows)
            .filter(F.col("iso3_code") != "")
            .dropDuplicates(["iso3_code"])
        )
        dim_country.write.mode("overwrite").parquet(str(PROCESSED_DIR / "dim_country"))
        country_count = dim_country.count()

        # 2. CPI Inflation & GDP -> fact_country_indicators
        def _load_indicator(filename: str, value_col: str):
            raw = json.loads((RAW_WB_DIR / filename).read_text(encoding="utf-8"))
            rows = [
                {
                    "iso3_code": str(r.get("countryiso3code", "")).strip().upper(),
                    "year": int(r["date"]) if str(r.get("date", "")).isdigit() else None,
                    value_col: float(r["value"]) if r.get("value") is not None else None,
                }
                for r in raw
            ]
            return spark.createDataFrame(rows)

        cpi_df = _load_indicator("cpi_inflation.json", "cpi_inflation_rate")
        gdp_df = _load_indicator("gdp_current_usd.json", "gdp_current_usd")

        joined = cpi_df.join(gdp_df, on=["iso3_code", "year"], how="full_outer")
        checked = joined.count()

        valid_cond = (
            F.col("iso3_code").isNotNull()
            & (F.col("iso3_code") != "")
            & F.col("year").isNotNull()
            & (F.col("cpi_inflation_rate").isNotNull() | F.col("gdp_current_usd").isNotNull())
        )
        bad = joined.filter(~valid_cond)
        good = joined.filter(valid_cond)

        rejected = write_quarantine_df(
            bad,
            stage_name="spark_clean",
            source_name="WORLDBANK",
            reason="missing_cpi_and_gdp",
        )

        fact_ind = (
            good.withColumn("date_key", F.col("year").cast(IntegerType()) * F.lit(10000) + F.lit(101))
            .withColumn("cpi_inflation_rate", F.col("cpi_inflation_rate").cast(DoubleType()))
            .withColumn("gdp_current_usd", F.col("gdp_current_usd").cast(DoubleType()))
            .withColumn("source_name", F.lit("WORLDBANK"))
            .select(
                "date_key",
                "iso3_code",
                "year",
                "cpi_inflation_rate",
                "gdp_current_usd",
                "source_name",
            )
            .dropDuplicates(["date_key", "iso3_code", "source_name"])
        )
        fact_ind.write.mode("overwrite").parquet(str(PROCESSED_DIR / "fact_country_indicators"))
        ind_count = fact_ind.count()

        audit = [
            build_audit_record(
                stage_name="spark_clean",
                source_name="WORLDBANK",
                check_name="wb_macro_non_null_check",
                rows_checked=checked,
                rows_passed=ind_count,
                rows_rejected=rejected,
                details="Cleaned World Bank CPI inflation & GDP current USD (2015–2025)",
            )
        ]
        save_audit_records(audit)

        logger.info(
            "Wrote %d dim_country rows and %d fact_country_indicators rows to data/processed/",
            country_count,
            ind_count,
        )
        return {"dim_country": country_count, "fact_country_indicators": ind_count}
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    print(run_clean_macro())
