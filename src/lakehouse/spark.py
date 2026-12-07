"""Spark session factory: Databricks when available, local Spark otherwise.

Local mode uses Delta Lake by default. Set ``LAKEHOUSE_TABLE_FORMAT=parquet`` to run the
pipeline without Delta jars (offline sandboxes). The parquet mode is a development fallback
only: it emulates MERGE with an anti-join rewrite and has no versioning.
"""

from __future__ import annotations

import os
import tempfile


def on_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def table_format() -> str:
    return os.environ.get("LAKEHOUSE_TABLE_FORMAT", "delta").lower()


def get_spark(app_name: str = "trm-colcap-lakehouse", warehouse_dir: str | None = None):
    from pyspark.sql import SparkSession

    if on_databricks():
        return SparkSession.builder.getOrCreate()

    warehouse = warehouse_dir or os.environ.get("LAKEHOUSE_WAREHOUSE") or tempfile.mkdtemp(
        prefix="lakehouse_wh_"
    )
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
    )
    if table_format() == "delta":
        from delta import configure_spark_with_delta_pip

        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
