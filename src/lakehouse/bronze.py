"""Bronze layer: append-only, versioned copies of the landed records.

* On Databricks the landing folder is read with Auto Loader (``cloudFiles``) and
  ``trigger(availableNow=True)`` so each run only processes files it has not seen.
* Locally (and for full refreshes) the folder is read as a plain batch.
* Both paths write through the same insert-only MERGE on ``_record_hash``, so landing the same
  data twice never creates duplicates. Delta table history provides time travel.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from lakehouse.config import Settings
from lakehouse.ops import utcnow
from lakehouse.spark import on_databricks
from lakehouse.store import count_rows, ensure_table, merge_insert_only

log = logging.getLogger(__name__)

META_FIELDS = ["_source", "_source_url", "_extracted_at_utc", "_license"]
SOURCES = {
    "trm": {
        "table": "trm_raw",
        "business": ["valor", "unidad", "vigenciadesde", "vigenciahasta"],
    },
    "colcap": {
        "table": "colcap_raw",
        "business": ["trade_date", "value", "origin"],
    },
    "colcap_monthly": {
        "table": "colcap_monthly_sdmx",
        "business": ["period", "value", "unit_measure"],
    },
}
# Fields that identify a record. ``origin`` is provenance, not content, so it is excluded.
HASH_FIELDS = {
    "trm": ["valor", "unidad", "vigenciadesde", "vigenciahasta"],
    "colcap": ["trade_date", "value"],
    "colcap_monthly": ["period", "value", "unit_measure"],
}


def landing_schema(source: str) -> StructType:
    names = SOURCES[source]["business"] + META_FIELDS
    return StructType([StructField(n, StringType()) for n in names])


def bronze_schema(source: str) -> StructType:
    fields = list(landing_schema(source).fields)
    fields += [
        StructField("_ingested_at", TimestampType()),
        StructField("_source_file", StringType()),
        StructField("_record_hash", StringType()),
    ]
    return StructType(fields)


def with_bronze_columns(df: DataFrame, source: str, ingested_at: datetime) -> DataFrame:
    parts = [F.coalesce(F.col(c), F.lit("")) for c in HASH_FIELDS[source]]
    cols = [F.col(f.name) for f in landing_schema(source).fields]
    return df.select(
        *cols,
        F.lit(ingested_at).cast("timestamp").alias("_ingested_at"),
        F.col("_file_path").alias("_source_file"),
        F.sha2(F.concat_ws("||", *parts), 256).alias("_record_hash"),
    )


def _foreach_batch(spark: SparkSession, table: str, source: str, ingested_at, stats: dict):
    def fn(batch_df: DataFrame, batch_id: int) -> None:
        shaped = with_bronze_columns(batch_df, source, ingested_at)
        before = count_rows(spark, table)
        stats["rows_in"] += shaped.count()
        merge_insert_only(spark, shaped, table, ["_record_hash"])
        stats["rows_out"] += count_rows(spark, table) - before

    return fn


def _ingest_source(spark, settings: Settings, source: str, batch: bool, ingested_at) -> dict:
    table = settings.table("bronze", SOURCES[source]["table"])
    ensure_table(spark, table, bronze_schema(source))
    stats = {"rows_in": 0, "rows_out": 0}
    folder = settings.source_dir(source)
    if not os.path.isdir(folder):
        log.warning("landing folder %s does not exist yet; nothing to ingest", folder)
        return stats
    fn = _foreach_batch(spark, table, source, ingested_at, stats)
    if batch:
        df = spark.read.schema(landing_schema(source)).json(f"{folder}/ingest_date=*/*.jsonl")
        fn(df.select("*", F.col("_metadata.file_path").alias("_file_path")), 0)
        return stats
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("pathGlobFilter", "*.jsonl")
        .option("recursiveFileLookup", "true")
        .schema(landing_schema(source))
        .load(folder)
        # ``_metadata`` is not part of the batch DataFrame, so carry the file path explicitly.
        .select("*", F.col("_metadata.file_path").alias("_file_path"))
    )
    query = (
        stream.writeStream.foreachBatch(fn)
        .option("checkpointLocation", settings.checkpoint_dir(source))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return stats


def run_bronze(spark, settings: Settings, full_refresh: bool = False) -> tuple[int, int]:
    """Ingest both sources. Returns ``(rows_read, rows_inserted)``.

    ``full_refresh`` re-reads every landed file as a batch. The MERGE keeps it idempotent, so
    the Auto Loader checkpoint does not need to be touched.
    """
    batch = full_refresh or not on_databricks()
    ingested_at = utcnow()
    total_in = total_out = 0
    for source in SOURCES:
        s = _ingest_source(spark, settings, source, batch, ingested_at)
        log.info("bronze %s: read=%d inserted=%d", source, s["rows_in"], s["rows_out"])
        total_in += s["rows_in"]
        total_out += s["rows_out"]
    return total_in, total_out
