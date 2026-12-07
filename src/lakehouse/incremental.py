"""Watermark helper shared by silver and gold."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.store import max_value


def min_changed_date(
    spark: SparkSession,
    source: DataFrame,
    source_ts_col: str,
    date_col: str,
    target: str,
    target_ts_col: str,
    full_refresh: bool = False,
):
    """Earliest ``date_col`` among source rows newer than the target watermark.

    The watermark is ``max(target_ts_col)`` of the target table. Returns ``None`` when there is
    nothing new, and the earliest date overall when the target is empty or ``full_refresh``.
    """
    wm = None if full_refresh else max_value(spark, target, target_ts_col)
    new = source if wm is None else source.filter(F.col(source_ts_col) > F.lit(wm))
    return new.agg(F.min(date_col)).first()[0]
