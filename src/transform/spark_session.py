"""Shared lightweight PySpark session factory tuned for an 8 GB RAM laptop."""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "PayPulseETL") -> SparkSession:
    """Create or reuse a lean local[2] SparkSession with bounded memory."""
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
