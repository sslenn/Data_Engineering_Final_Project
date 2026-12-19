"""PySpark job: clean FRB & BIS payment datasets, convert FX to USD, map 4 channels -> Parquet."""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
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
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"

ISO2_TO_ISO3 = {
    "US": "USA",
    "DE": "DEU",
    "FR": "FRA",
    "IT": "ITA",
    "ES": "ESP",
    "NL": "NLD",
    "GB": "GBR",
    "JP": "JPN",
    "KR": "KOR",
    "AU": "AUS",
    "CA": "CAN",
    "SG": "SGP",
}


def _map_channel_cols(raw_code_col: F.Column):
    """Map standardized raw_method_code -> (channel_group, is_digital)."""
    channel = (
        F.when(raw_code_col.isin("FRB_ATM_CASH", "BIS_CASH_WITHDRAWAL"), F.lit("Cash"))
        .when(
            raw_code_col.isin(
                "FRB_DEBIT_NONPREPAID",
                "FRB_PREPAID_GP",
                "FRB_PREPAID_PL",
                "FRB_PREPAID_EBT",
                "FRB_CREDIT_GP",
                "FRB_CREDIT_PL",
                "BIS_CARD_EMONEY",
            ),
            F.lit("Card"),
        )
        .when(
            raw_code_col.isin(
                "FRB_ACH_CREDIT",
                "FRB_ACH_DEBIT",
                "FRB_CHECK",
                "BIS_CREDIT_TRANSFER",
                "BIS_DIRECT_DEBIT",
                "BIS_CHEQUE",
            ),
            F.lit("Electronic Transfer"),
        )
        .when(raw_code_col.isin("BIS_MONEY_REMITTANCE"), F.lit("Mobile"))
        .otherwise(F.lit("UNKNOWN"))
    )
    is_digital = F.when(channel == F.lit("Cash"), F.lit(False)).otherwise(F.lit(True))
    return channel, is_digital


def _clean_frb(spark: SparkSession) -> tuple[DataFrame, list[dict]]:
    path = str(RAW_DIR / "frb" / "frb_payments_raw.csv")
    df = spark.read.option("header", "true").csv(path)
    checked = df.count()

    parsed = df.select(
        F.lit("FRB").alias("source_name"),
        F.upper(F.trim(F.col("iso3_code"))).alias("iso3_code"),
        F.col("year").cast(IntegerType()).alias("year"),
        F.trim(F.col("raw_method_code")).alias("raw_method_code"),
        F.trim(F.col("method_name")).alias("method_name"),
        F.col("transaction_volume").cast(DoubleType()).alias("transaction_volume"),
        F.col("transaction_value_usd").cast(DoubleType()).alias("transaction_value_usd"),
    )

    valid_cond = (
        F.col("iso3_code").isNotNull()
        & F.col("year").isNotNull()
        & F.col("raw_method_code").isNotNull()
        & (F.col("transaction_volume").isNotNull() | F.col("transaction_value_usd").isNotNull())
    )
    bad = parsed.filter(~valid_cond)
    good = parsed.filter(valid_cond)
    rejected = write_quarantine_df(
        bad,
        stage_name="spark_clean",
        source_name="FRB",
        reason="missing_key_or_metric",
    )
    audit = [
        build_audit_record(
            stage_name="spark_clean",
            source_name="FRB",
            check_name="frb_non_null_metrics",
            rows_checked=checked,
            rows_passed=good.count(),
            rows_rejected=rejected,
            details="Validated FRB Table 1 leaf rows in explicit units (count & USD)",
        )
    ]
    return good, audit


def _clean_bis(spark: SparkSession) -> tuple[DataFrame, list[dict]]:
    cashless_path = str(RAW_DIR / "bis" / "bis_cashless_raw.csv")
    fx_path = str(RAW_DIR / "bis" / "bis_fx_raw.csv")

    raw = spark.read.option("header", "true").csv(cashless_path)
    raw_total = raw.count()

    # Keep ONLY non-overlapping top-level instrument totals (prevents double counting!)
    title_clean = F.lower(F.trim(F.col("title")))
    code_expr = (
        F.when(
            (F.col("instrument_type") == "B") & title_clean.endswith(", credit transfers"),
            F.lit("BIS_CREDIT_TRANSFER"),
        )
        .when(
            (F.col("instrument_type") == "C") & title_clean.endswith(", direct debits"),
            F.lit("BIS_DIRECT_DEBIT"),
        )
        .when(
            (F.col("instrument_type") == "D") & title_clean.endswith(", cheques"),
            F.lit("BIS_CHEQUE"),
        )
        .when(
            (F.col("instrument_type") == "F")
            & title_clean.endswith(
                ", card and e-money payments with cards and e-money issued inside the country"
            ),
            F.lit("BIS_CARD_EMONEY"),
        )
        .when(
            (F.col("instrument_type") == "R") & title_clean.endswith(", money remittances"),
            F.lit("BIS_MONEY_REMITTANCE"),
        )
        .when(
            (F.col("instrument_type") == "M") & title_clean.endswith(", cash withdrawals"),
            F.lit("BIS_CASH_WITHDRAWAL"),
        )
    )

    method_name_expr = (
        F.when(F.col("raw_method_code") == "BIS_CREDIT_TRANSFER", F.lit("Credit transfers"))
        .when(F.col("raw_method_code") == "BIS_DIRECT_DEBIT", F.lit("Direct debits"))
        .when(F.col("raw_method_code") == "BIS_CHEQUE", F.lit("Cheques"))
        .when(F.col("raw_method_code") == "BIS_CARD_EMONEY", F.lit("Card & e-money payments"))
        .when(F.col("raw_method_code") == "BIS_MONEY_REMITTANCE", F.lit("Money remittances"))
        .when(F.col("raw_method_code") == "BIS_CASH_WITHDRAWAL", F.lit("Cash withdrawals"))
    )

    iso_map = F.create_map([F.lit(x) for pair in ISO2_TO_ISO3.items() for x in pair])

    filtered = (
        raw.withColumn("raw_method_code", code_expr)
        .filter(F.col("raw_method_code").isNotNull())
        .withColumn("iso3_code", iso_map[F.upper(F.trim(F.col("rep_cty")))])
        .withColumn("year", F.col("time_period").cast(IntegerType()))
        .withColumn("obs_num", F.col("obs_value").cast(DoubleType()))
        .withColumn("unit_mult_int", F.coalesce(F.col("unit_mult").cast(IntegerType()), F.lit(0)))
        .withColumn("scaled_value", F.col("obs_num") * F.pow(F.lit(10.0), F.col("unit_mult_int")))
        .withColumn("method_name", method_name_expr)
    )
    filtered_count = filtered.count()

    # Quarantine rows with missing/invalid numeric values or negative values
    invalid_cond = (
        F.col("iso3_code").isNull()
        | F.col("year").isNull()
        | F.col("obs_num").isNull()
        | (F.col("obs_num") < 0)
    )
    bad = filtered.filter(invalid_cond)
    good = filtered.filter(~invalid_cond)
    rejected = write_quarantine_df(
        bad.select("rep_cty", "year", "measure", "raw_method_code", "obs_value", "title"),
        stage_name="spark_clean",
        source_name="BIS",
        reason="null_or_negative_obs_value",
    )

    # Load FX rates (local currency per 1 USD) and convert value rows to USD
    fx = (
        spark.read.option("header", "true")
        .csv(fx_path)
        .select(
            F.upper(F.trim(F.col("currency"))).alias("fx_currency"),
            F.col("time_period").cast(IntegerType()).alias("fx_year"),
            F.col("obs_value").cast(DoubleType()).alias("local_per_usd"),
        )
        .filter(F.col("local_per_usd").isNotNull() & (F.col("local_per_usd") > 0))
        .dropDuplicates(["fx_currency", "fx_year"])
    )

    volumes = (
        good.filter(F.col("measure") == "N")
        .groupBy("iso3_code", "year", "raw_method_code", "method_name")
        .agg(F.sum("scaled_value").alias("transaction_volume"))
    )

    values = (
        good.filter(F.col("measure") == "V")
        .join(
            fx,
            (F.upper(F.trim(good["unit_measure"])) == fx["fx_currency"])
            & (good["year"] == fx["fx_year"]),
            "left",
        )
        .withColumn(
            "value_usd",
            F.when(F.upper(F.trim(F.col("unit_measure"))) == "USD", F.col("scaled_value"))
            .when(F.col("local_per_usd").isNotNull(), F.col("scaled_value") / F.col("local_per_usd"))
            .otherwise(F.lit(None).cast(DoubleType())),
        )
        .groupBy("iso3_code", "year", "raw_method_code", "method_name")
        .agg(F.sum("value_usd").alias("transaction_value_usd"))
    )

    combined = (
        volumes.join(values, on=["iso3_code", "year", "raw_method_code", "method_name"], how="full_outer")
        .withColumn("source_name", F.lit("BIS"))
        .select(
            "source_name",
            "iso3_code",
            "year",
            "raw_method_code",
            "method_name",
            "transaction_volume",
            "transaction_value_usd",
        )
    )

    audit = [
        build_audit_record(
            stage_name="spark_clean",
            source_name="BIS",
            check_name="bis_top_level_and_numeric_check",
            rows_checked=filtered_count,
            rows_passed=good.count(),
            rows_rejected=rejected,
            details=(
                f"Filtered {raw_total} raw series rows -> {filtered_count} non-overlapping top-level rows; "
                "FX converted to USD via WS_XRU"
            ),
        )
    ]
    return combined, audit


def run_clean_payments() -> dict[str, int]:
    """Run full PySpark cleaning for FRB + BIS payments and write Parquet."""
    spark = get_spark_session("PayPulse-CleanPayments")
    try:
        frb_df, frb_audit = _clean_frb(spark)
        bis_df, bis_audit = _clean_bis(spark)

        unified = frb_df.unionByName(bis_df)
        channel_col, is_digital_col = _map_channel_cols(F.col("raw_method_code"))

        # Add standardized channel group, date_key (YYYY0101), and share % within (country, year, source)
        vol_window = Window.partitionBy("iso3_code", "year", "source_name")
        final_df = (
            unified.withColumn("channel_group", channel_col)
            .withColumn("is_digital", is_digital_col)
            .withColumn("date_key", F.col("year") * F.lit(10000) + F.lit(101))
            .withColumn(
                "total_vol_group",
                F.sum(F.coalesce(F.col("transaction_volume"), F.lit(0.0))).over(vol_window),
            )
            .withColumn(
                "channel_share_pct",
                F.when(
                    F.col("total_vol_group") > 0,
                    F.round(
                        F.lit(100.0)
                        * F.coalesce(F.col("transaction_volume"), F.lit(0.0))
                        / F.col("total_vol_group"),
                        3,
                    ),
                ).otherwise(F.lit(None).cast(DoubleType())),
            )
            .drop("total_vol_group")
            .dropDuplicates(["date_key", "iso3_code", "raw_method_code", "source_name"])
        )

        # Write dimension seed Parquet (dim_payment_method) + partitioned fact Parquet
        dim_methods = (
            final_df.select("raw_method_code", "method_name", "channel_group", "is_digital")
            .dropDuplicates(["raw_method_code"])
            .orderBy("raw_method_code")
        )
        dim_methods.write.mode("overwrite").parquet(str(PROCESSED_DIR / "dim_payment_method"))

        fact_out = final_df.select(
            "date_key",
            "iso3_code",
            "raw_method_code",
            "year",
            "transaction_volume",
            "transaction_value_usd",
            "channel_share_pct",
            "source_name",
        )
        fact_out.write.mode("overwrite").partitionBy("year").parquet(
            str(PROCESSED_DIR / "fact_payments")
        )

        fact_count = fact_out.count()
        method_count = dim_methods.count()
        audit_records = frb_audit + bis_audit
        save_audit_records(audit_records)

        logger.info(
            "Wrote %d fact_payments rows and %d dim_payment_method rows to data/processed/",
            fact_count,
            method_count,
        )
        return {"fact_payments": fact_count, "dim_payment_method": method_count}
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    print(run_clean_payments())
