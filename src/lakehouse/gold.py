"""Gold layer: modelling features for the thesis (COLCAP volatility with TRM as regressor).

* ``gold.market_features``: one row per COLCAP trading day with returns, rolling realised
  volatility, rolling correlation and lagged features.
* ``gold.market_monthly``: monthly summary.
* ``gold.v_thesis_dataset``: view with only the rows whose rolling windows are complete.

The TRM used here is the forward-filled series from silver (``trm_ffill``); ``trm_is_filled``
tells the modeller which observations were carried forward.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    StructField,
    StructType,
    TimestampType,
)

from lakehouse.config import Settings
from lakehouse.incremental import min_changed_date
from lakehouse.ops import utcnow
from lakehouse.store import ensure_table, merge_upsert

log = logging.getLogger(__name__)

VOL_WINDOWS = (5, 21, 63)
CORR_WINDOW = 63
LAGS = (1, 2, 3, 4, 5)

INPUT_SCHEMA = StructType(
    [
        StructField("trade_date", DateType()),
        StructField("colcap_close", DoubleType()),
        StructField("trm", DoubleType()),
        StructField("trm_is_filled", BooleanType()),
    ]
)


def compute_features(df: DataFrame, annualization_days: int = 252) -> DataFrame:
    """Pure transformation from ``(trade_date, colcap_close, trm, trm_is_filled)``."""
    ann = F.sqrt(F.lit(float(annualization_days)))
    w = Window.orderBy("trade_date")

    d = df.select("trade_date", "colcap_close", "trm", "trm_is_filled")
    d = d.withColumn("_c_prev", F.lag("colcap_close").over(w)).withColumn(
        "_t_prev", F.lag("trm").over(w)
    )
    d = (
        d.withColumn("colcap_ret", F.col("colcap_close") / F.col("_c_prev") - 1)
        .withColumn("colcap_log_ret", F.log(F.col("colcap_close") / F.col("_c_prev")))
        .withColumn("trm_ret", F.col("trm") / F.col("_t_prev") - 1)
        .withColumn("trm_log_ret", F.log(F.col("trm") / F.col("_t_prev")))
        .withColumn("colcap_abs_ret", F.abs(F.col("colcap_log_ret")))
        .drop("_c_prev", "_t_prev")
    )

    def rolling(n: int):
        return w.rowsBetween(-(n - 1), 0)

    for n in VOL_WINDOWS:
        complete = F.count("colcap_log_ret").over(rolling(n)) == n
        std = F.stddev_samp("colcap_log_ret").over(rolling(n)) * ann
        d = d.withColumn(f"colcap_vol_{n}", F.when(complete, std)).withColumn(
            f"is_complete_window_{n}", F.col(f"colcap_vol_{n}").isNotNull()
        )
    trm_complete = F.count("trm_log_ret").over(rolling(21)) == 21
    d = d.withColumn(
        "trm_vol_21",
        F.when(trm_complete, F.stddev_samp("trm_log_ret").over(rolling(21)) * ann),
    )
    both = F.count(F.col("colcap_log_ret") * F.col("trm_log_ret")).over(rolling(CORR_WINDOW))
    d = d.withColumn(
        "ret_corr_63",
        F.when(
            both == CORR_WINDOW,
            F.corr("colcap_log_ret", "trm_log_ret").over(rolling(CORR_WINDOW)),
        ),
    )
    lag_cols = []
    for k in LAGS:
        d = (
            d.withColumn(f"colcap_log_ret_lag{k}", F.lag("colcap_log_ret", k).over(w))
            .withColumn(f"trm_log_ret_lag{k}", F.lag("trm_log_ret", k).over(w))
            .withColumn(f"colcap_vol_21_lag{k}", F.lag("colcap_vol_21", k).over(w))
        )
        lag_cols += [f"colcap_log_ret_lag{k}", f"trm_log_ret_lag{k}", f"colcap_vol_21_lag{k}"]

    d = d.withColumn("day_of_week", ((F.dayofweek("trade_date") + 5) % 7) + 1).withColumn(
        "month", F.month("trade_date")
    )
    required = ["colcap_vol_63", "trm_vol_21", "ret_corr_63", *lag_cols]
    complete_all = F.lit(True)
    for c in required:
        complete_all = complete_all & F.col(c).isNotNull()
    return d.withColumn("is_complete_window", complete_all)


def features_schema(annualization_days: int = 252) -> StructType:
    return compute_features(_empty(INPUT_SCHEMA), annualization_days).schema


def _empty(schema: StructType) -> DataFrame:
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession().createDataFrame([], schema)


def target_schema(settings: Settings) -> StructType:
    base = features_schema(settings.annualization_days)
    return StructType(
        [
            *base.fields,
            StructField("_market_processed_at", TimestampType()),
            StructField("_processed_at", TimestampType()),
        ]
    )


def build_features(spark, settings: Settings, full_refresh: bool, run_ts) -> tuple[int, int]:
    market = spark.table(settings.table("silver", "market_daily")).filter(~F.col("colcap_missing"))
    target = settings.table("gold", "market_features")
    ensure_table(spark, target, target_schema(settings))
    changed = min_changed_date(
        spark, market, "_processed_at", "trade_date", target, "_market_processed_at", full_refresh
    )
    if changed is None:
        log.info("gold.market_features: nothing new")
        return 0, 0
    history = settings.gold_history_rows
    prior = (
        market.filter(F.col("trade_date") < F.lit(changed))
        .orderBy(F.col("trade_date").desc())
        .limit(history)
        .agg(F.min("trade_date"))
        .first()[0]
    )
    input_start = prior if prior is not None else changed
    src = market.filter(F.col("trade_date") >= F.lit(input_start)).select(
        "trade_date",
        "colcap_close",
        F.col("trm_ffill").alias("trm"),
        "trm_is_filled",
        F.col("_processed_at").alias("_market_processed_at"),
    )
    feats = compute_features(src.drop("_market_processed_at"), settings.annualization_days)
    feats = feats.join(src.select("trade_date", "_market_processed_at"), "trade_date", "left")
    out = feats.filter(F.col("trade_date") >= F.lit(changed)).withColumn(
        "_processed_at", F.lit(run_ts).cast("timestamp")
    )
    n = out.count()
    merge_upsert(spark, out, target, ["trade_date"])
    return market.count(), n


def build_monthly(spark, settings: Settings, run_ts) -> int:
    feats = spark.table(settings.table("gold", "market_features"))
    target = settings.table("gold", "market_monthly")
    ann = F.sqrt(F.lit(float(settings.annualization_days)))
    monthly = (
        feats.withColumn("month_start", F.trunc("trade_date", "month"))
        .groupBy("month_start")
        .agg(
            F.count("*").alias("trading_days"),
            F.max_by("colcap_close", "trade_date").alias("colcap_month_close"),
            F.max_by("trm", "trade_date").alias("trm_month_close"),
            (F.stddev_samp("colcap_log_ret") * ann).alias("colcap_realized_vol"),
            (F.stddev_samp("trm_log_ret") * ann).alias("trm_realized_vol"),
            F.max("trade_date").alias("last_trade_date"),
        )
    )
    w = Window.orderBy("month_start")
    last_month = F.trunc(F.max("last_trade_date").over(Window.partitionBy()), "month")
    monthly = (
        monthly.withColumn(
            "colcap_month_return",
            F.col("colcap_month_close") / F.lag("colcap_month_close").over(w) - 1,
        )
        .withColumn(
            "trm_month_return", F.col("trm_month_close") / F.lag("trm_month_close").over(w) - 1
        )
        .withColumn("is_complete_month", F.col("month_start") < last_month)
        .withColumn("_processed_at", F.lit(run_ts).cast("timestamp"))
        .drop("last_trade_date")
    )
    ensure_table(spark, target, monthly.schema)
    merge_upsert(spark, monthly, target, ["month_start"])
    return monthly.count()


THESIS_VIEW_EXCLUDE = ("_market_processed_at", "_processed_at")


def create_thesis_view(spark, settings: Settings) -> None:
    feats = settings.table("gold", "market_features")
    cols = [c for c in spark.table(feats).columns if c not in THESIS_VIEW_EXCLUDE]
    select = ", ".join(f"`{c}`" for c in cols)
    spark.sql(
        f"CREATE OR REPLACE VIEW {settings.table('gold', 'v_thesis_dataset')} AS "
        f"SELECT {select} FROM {feats} WHERE is_complete_window"
    )


def run_gold(spark, settings: Settings, full_refresh: bool = False) -> tuple[int, int]:
    run_ts = utcnow()
    rows_in, rows_out = build_features(spark, settings, full_refresh, run_ts)
    build_monthly(spark, settings, run_ts)
    create_thesis_view(spark, settings)
    return rows_in, rows_out
