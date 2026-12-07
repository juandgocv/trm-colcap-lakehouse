"""Silver layer: typed, de-duplicated, calendar-aligned daily tables.

Policy: no forward-fill is applied to ``trm``. Gaps are only flagged. A separate ``trm_ffill``
column (with ``trm_is_filled``) is provided for consumers that need a continuous series.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lakehouse.calendar import calendar_df
from lakehouse.config import Settings
from lakehouse.incremental import min_changed_date
from lakehouse.ops import utcnow
from lakehouse.store import ensure_table, merge_upsert

log = logging.getLogger(__name__)

TRM_DAILY_SCHEMA = StructType(
    [
        StructField("rate_date", DateType()),
        StructField("trm", DoubleType()),
        StructField("unit", StringType()),
        StructField("is_business_day", BooleanType()),
        StructField("valid_from", DateType()),
        StructField("valid_to", DateType()),
        StructField("_extracted_at_utc", TimestampType()),
        StructField("_bronze_ingested_at", TimestampType()),
        StructField("_record_hash", StringType()),
        StructField("_processed_at", TimestampType()),
    ]
)
COLCAP_DAILY_SCHEMA = StructType(
    [
        StructField("trade_date", DateType()),
        StructField("close", DoubleType()),
        StructField("_extracted_at_utc", TimestampType()),
        StructField("_bronze_ingested_at", TimestampType()),
        StructField("_record_hash", StringType()),
        StructField("_processed_at", TimestampType()),
    ]
)
MARKET_DAILY_SCHEMA = StructType(
    [
        StructField("trade_date", DateType()),
        StructField("colcap_close", DoubleType()),
        StructField("trm", DoubleType()),
        StructField("is_col_holiday", BooleanType()),
        StructField("is_business_day", BooleanType()),
        StructField("colcap_missing", BooleanType()),
        StructField("trm_missing", BooleanType()),
        StructField("trm_ffill", DoubleType()),
        StructField("trm_is_filled", BooleanType()),
        StructField("_silver_processed_at", TimestampType()),
        StructField("_processed_at", TimestampType()),
    ]
)


def _date10(col: str):
    return F.substring(F.col(col), 1, 10).try_cast("date")


# ---- TRM -----------------------------------------------------------------------------------
def typed_trm(bronze: DataFrame) -> DataFrame:
    return bronze.select(
        F.col("valor").try_cast("double").alias("trm"),
        F.col("unidad").alias("unit"),
        _date10("vigenciadesde").alias("valid_from"),
        _date10("vigenciahasta").alias("valid_to_raw"),
        F.col("_extracted_at_utc").try_cast("timestamp").alias("_extracted_at_utc"),
        F.col("_ingested_at").alias("_bronze_ingested_at"),
        F.col("_record_hash"),
    )


def expand_trm(typed: DataFrame, start: date | None, spark: SparkSession, run_ts) -> DataFrame:
    """One row per calendar date, latest extraction wins, ranges expanded."""
    valid = typed.filter(F.col("trm").isNotNull() & F.col("valid_from").isNotNull())
    valid = valid.withColumn(
        "valid_to", F.greatest(F.coalesce(F.col("valid_to_raw"), F.col("valid_from")), "valid_from")
    )
    if start is not None:
        valid = valid.filter(F.col("valid_to") >= F.lit(start))
    expanded = valid.withColumn(
        "rate_date", F.explode(F.sequence(F.col("valid_from"), F.col("valid_to")))
    )
    if start is not None:
        expanded = expanded.filter(F.col("rate_date") >= F.lit(start))
    w = Window.partitionBy("rate_date").orderBy(
        F.col("_extracted_at_utc").desc_nulls_last(),
        F.col("valid_from").desc(),
        F.col("_bronze_ingested_at").desc_nulls_last(),
    )
    best = expanded.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    bounds = best.agg(F.min("rate_date"), F.max("rate_date")).first()
    if bounds[0] is None:
        return best.limit(0)
    cal = calendar_df(spark, bounds[0], bounds[1]).select("cal_date", "is_business_day")
    return (
        best.join(cal, best.rate_date == cal.cal_date, "left")
        .withColumn("_processed_at", F.lit(run_ts).cast("timestamp"))
        .select(*[f.name for f in TRM_DAILY_SCHEMA.fields])
    )


def build_trm_daily(spark, settings: Settings, full_refresh: bool, run_ts) -> tuple[int, int]:
    bronze = spark.table(settings.table("bronze", "trm_raw"))
    target = settings.table("silver", "trm_daily")
    ensure_table(spark, target, TRM_DAILY_SCHEMA)
    typed = typed_trm(bronze)
    changed = min_changed_date(
        spark, typed, "_bronze_ingested_at", "valid_from", target, "_bronze_ingested_at",
        full_refresh,
    )  # fmt: skip
    if changed is None:
        log.info("silver.trm_daily: nothing new")
        return 0, 0
    start = None if full_refresh else changed - timedelta(days=settings.silver_lookback_days)
    if not full_refresh and spark.table(target).limit(1).count() == 0:
        start = None
    out = expand_trm(typed, start, spark, run_ts)
    n = out.count()
    merge_upsert(spark, out, target, ["rate_date"])
    return typed.count(), n


# ---- COLCAP --------------------------------------------------------------------------------
def build_colcap_daily(spark, settings: Settings, full_refresh: bool, run_ts) -> tuple[int, int]:
    bronze = spark.table(settings.table("bronze", "colcap_raw"))
    target = settings.table("silver", "colcap_daily")
    ensure_table(spark, target, COLCAP_DAILY_SCHEMA)
    typed = bronze.select(
        _date10("trade_date").alias("trade_date"),
        F.col("value").try_cast("double").alias("close"),
        F.col("_extracted_at_utc").try_cast("timestamp").alias("_extracted_at_utc"),
        F.col("_ingested_at").alias("_bronze_ingested_at"),
        F.col("_record_hash"),
    )
    rejected = typed.filter(F.col("trade_date").isNull()).count()
    if rejected:
        log.warning("silver.colcap_daily: dropping %d rows with unparseable dates", rejected)
    typed = typed.filter(F.col("trade_date").isNotNull())
    changed = min_changed_date(
        spark, typed, "_bronze_ingested_at", "trade_date", target, "_bronze_ingested_at",
        full_refresh,
    )  # fmt: skip
    if changed is None:
        log.info("silver.colcap_daily: nothing new")
        return 0, 0
    empty = spark.table(target).limit(1).count() == 0
    src = typed
    if not (full_refresh or empty):
        src = typed.filter(
            F.col("trade_date") >= F.lit(changed - timedelta(days=settings.silver_lookback_days))
        )
    w = Window.partitionBy("trade_date").orderBy(
        F.col("_extracted_at_utc").desc_nulls_last(),
        F.col("_bronze_ingested_at").desc_nulls_last(),
    )
    out = (
        src.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .drop("_rn")
        .withColumn("_processed_at", F.lit(run_ts).cast("timestamp"))
        .select(*[f.name for f in COLCAP_DAILY_SCHEMA.fields])
    )
    n = out.count()
    merge_upsert(spark, out, target, ["trade_date"])
    return typed.count(), n


# ---- market (join) -------------------------------------------------------------------------
def build_market_frame(
    spark, trm: DataFrame, colcap: DataFrame, lo: date, hi: date, run_ts
) -> DataFrame:
    """Join COLCAP and TRM on the Colombian calendar between ``lo`` and ``hi``.

    Grain: every Colombian business day in range plus any day with a COLCAP close.
    """
    cal = calendar_df(spark, lo, hi)
    c = colcap.select("trade_date", F.col("close").alias("colcap_close"),
                      F.col("_processed_at").alias("_c_ts"))  # fmt: skip
    t = trm.select(F.col("rate_date"), "trm", F.col("_processed_at").alias("_t_ts"))
    grain = (
        cal.join(c, cal.cal_date == c.trade_date, "left")
        .filter(F.col("is_business_day") | F.col("colcap_close").isNotNull())
        .join(t, F.col("cal_date") == t.rate_date, "left")
        .select(
            F.col("cal_date").alias("trade_date"),
            "colcap_close",
            "trm",
            "is_col_holiday",
            "is_business_day",
            F.col("_c_ts"),
            F.col("_t_ts"),
        )
    )
    # carry-in: latest known TRM strictly before ``lo`` so forward fill is correct at the edge
    carry = (
        trm.filter(F.col("rate_date") < F.lit(lo))
        .orderBy(F.col("rate_date").desc())
        .limit(1)
        .select(
            F.col("rate_date").alias("trade_date"),
            F.lit(None).cast("double").alias("colcap_close"),
            "trm",
            F.lit(None).cast("boolean").alias("is_col_holiday"),
            F.lit(None).cast("boolean").alias("is_business_day"),
            F.lit(None).cast("timestamp").alias("_c_ts"),
            F.lit(None).cast("timestamp").alias("_t_ts"),
        )
    )
    w = Window.orderBy("trade_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    both = grain.unionByName(carry).withColumn("trm_ffill", F.last("trm", ignorenulls=True).over(w))
    return both.filter(F.col("trade_date") >= F.lit(lo)).select(
        "trade_date",
        "colcap_close",
        "trm",
        "is_col_holiday",
        "is_business_day",
        F.col("colcap_close").isNull().alias("colcap_missing"),
        F.col("trm").isNull().alias("trm_missing"),
        "trm_ffill",
        (F.col("trm").isNull() & F.col("trm_ffill").isNotNull()).alias("trm_is_filled"),
        F.coalesce(F.greatest("_c_ts", "_t_ts"), F.lit(run_ts).cast("timestamp")).alias(
            "_silver_processed_at"
        ),
        F.lit(run_ts).cast("timestamp").alias("_processed_at"),
    )


def build_market_daily(spark, settings: Settings, full_refresh: bool, run_ts) -> tuple[int, int]:
    trm = spark.table(settings.table("silver", "trm_daily"))
    colcap = spark.table(settings.table("silver", "colcap_daily"))
    target = settings.table("silver", "market_daily")
    ensure_table(spark, target, MARKET_DAILY_SCHEMA)
    hi_row = colcap.agg(F.min("trade_date"), F.max("trade_date")).first()
    if hi_row[0] is None:
        log.info("silver.market_daily: no COLCAP data")
        return 0, 0
    d1 = min_changed_date(
        spark, colcap, "_processed_at", "trade_date", target, "_silver_processed_at", full_refresh
    )
    d2 = min_changed_date(
        spark, trm, "_processed_at", "rate_date", target, "_silver_processed_at", full_refresh
    )
    changed = [d for d in (d1, d2) if d is not None]
    if not changed:
        log.info("silver.market_daily: nothing new")
        return 0, 0
    lo = max(min(changed), hi_row[0])
    out = build_market_frame(spark, trm, colcap, lo, hi_row[1], run_ts)
    n = out.count()
    merge_upsert(spark, out, target, ["trade_date"])
    return colcap.count(), n


def run_silver(spark, settings: Settings, full_refresh: bool = False) -> tuple[int, int]:
    run_ts = utcnow()
    a = build_trm_daily(spark, settings, full_refresh, run_ts)
    b = build_colcap_daily(spark, settings, full_refresh, run_ts)
    c = build_market_daily(spark, settings, full_refresh, run_ts)
    log.info("silver: trm=%s colcap=%s market=%s", a, b, c)
    return a[0] + b[0] + c[0], a[1] + b[1] + c[1]
