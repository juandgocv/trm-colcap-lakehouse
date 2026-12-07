"""Table helpers shared by every layer: create, upsert (MERGE) and insert-only merge.

On Delta the helpers issue real ``MERGE INTO`` statements. When ``LAKEHOUSE_TABLE_FORMAT`` is
``parquet`` (offline development only) the same semantics are emulated with an anti-join and
a rewrite through a staging table.
"""

from __future__ import annotations

import itertools
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from lakehouse.spark import table_format

log = logging.getLogger(__name__)
_counter = itertools.count()


def table_exists(spark: SparkSession, name: str) -> bool:
    return spark.catalog.tableExists(name)


def ensure_table(spark: SparkSession, name: str, schema: StructType) -> None:
    """Create an empty table with ``schema`` if it does not exist yet."""
    if table_exists(spark, name):
        return
    fmt = table_format()
    spark.createDataFrame([], schema).write.format(fmt).mode("ignore").saveAsTable(name)
    log.info("Created %s table %s", fmt, name)


def _dedupe(df: DataFrame, keys: list[str]) -> DataFrame:
    return df.dropDuplicates(keys)


def _cond(keys: list[str]) -> str:
    return " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)


def merge_upsert(spark: SparkSession, source: DataFrame, target: str, keys: list[str]) -> None:
    """Update matching rows and insert new rows (idempotent for a given source)."""
    _merge(spark, source, target, keys, update=True)


def merge_insert_only(
    spark: SparkSession, source: DataFrame, target: str, keys: list[str]
) -> None:
    """Insert rows whose key is absent; never touch existing rows."""
    _merge(spark, source, target, keys, update=False)


def _merge(spark, source: DataFrame, target: str, keys: list[str], update: bool) -> None:
    # Align column order with the target (works for both MERGE and append paths).
    cols = spark.table(target).columns
    src = _dedupe(source.select(*cols), keys)
    if table_format() == "delta":
        view = f"_merge_src_{next(_counter)}"
        src.createOrReplaceTempView(view)
        matched = "WHEN MATCHED THEN UPDATE SET *" if update else ""
        spark.sql(
            f"MERGE INTO {target} AS t USING {view} AS s ON {_cond(keys)} "
            f"{matched} WHEN NOT MATCHED THEN INSERT *"
        )
        spark.catalog.dropTempView(view)
        return

    # parquet fallback
    existing = spark.table(target)
    if update:
        kept = existing.join(src.select(*keys).distinct(), keys, "left_anti")
        combined = kept.unionByName(src)
        staging = f"{target}__stg{next(_counter)}"
        combined.write.format("parquet").mode("overwrite").saveAsTable(staging)
        spark.table(staging).write.format("parquet").mode("overwrite").saveAsTable(target)
        spark.sql(f"DROP TABLE IF EXISTS {staging}")
    else:
        fresh = src.join(existing.select(*keys).distinct(), keys, "left_anti")
        fresh.write.format("parquet").mode("append").saveAsTable(target)


def max_value(spark: SparkSession, table: str, column: str):
    if not table_exists(spark, table):
        return None
    return spark.table(table).agg(F.max(column)).first()[0]


def count_rows(spark: SparkSession, table: str) -> int:
    return spark.table(table).count() if table_exists(spark, table) else 0
