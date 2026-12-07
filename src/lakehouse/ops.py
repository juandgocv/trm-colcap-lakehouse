"""Operational tables, run logging and structured logging."""

from __future__ import annotations

import json
import logging
import os
import sys
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lakehouse.config import LAYERS, Settings
from lakehouse.spark import table_format
from lakehouse.store import ensure_table

log = logging.getLogger(__name__)

PIPELINE_RUNS_SCHEMA = StructType(
    [
        StructField("run_id", StringType()),
        StructField("task", StringType()),
        StructField("started_at", TimestampType()),
        StructField("finished_at", TimestampType()),
        StructField("status", StringType()),
        StructField("rows_in", LongType()),
        StructField("rows_out", LongType()),
        StructField("message", StringType()),
    ]
)

DQ_RESULTS_SCHEMA = StructType(
    [
        StructField("run_id", StringType()),
        StructField("table_name", StringType()),
        StructField("rule", StringType()),
        StructField("severity", StringType()),
        StructField("passed", BooleanType()),
        StructField("failed_count", LongType()),
        StructField("sample_bad_keys", StringType()),
        StructField("checked_at", TimestampType()),
    ]
)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in ("run_id", "task"):
            if hasattr(record, key):
                payload[key] = getattr(record, key)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def configure_logging(level: str | None = None) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level or os.environ.get("LOG_LEVEL", "INFO"))
    logging.getLogger("py4j").setLevel(logging.WARNING)


def new_run_id() -> str:
    return (
        os.environ.get("LAKEHOUSE_RUN_ID")
        or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    )


def utcnow() -> datetime:
    """Naive UTC timestamp, as Spark TimestampType expects with a UTC session time zone."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def create_schemas(spark, settings: Settings) -> None:
    for layer in LAYERS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {settings.qualified_schema(layer)}")


def create_landing_volume(spark, settings: Settings) -> None:
    if settings.catalog:
        spark.sql(
            f"CREATE VOLUME IF NOT EXISTS {settings.qualified_schema('ops')}.landing "
            "COMMENT 'Raw landing files (JSON lines) for TRM and COLCAP'"
        )


def ensure_ops_tables(spark, settings: Settings) -> None:
    ensure_table(spark, settings.table("ops", "pipeline_runs"), PIPELINE_RUNS_SCHEMA)
    ensure_table(spark, settings.table("ops", "dq_results"), DQ_RESULTS_SCHEMA)


class RunRecord:
    def __init__(self) -> None:
        self.rows_in: int | None = None
        self.rows_out: int | None = None
        self.message: str | None = None


@contextmanager
def run_log(spark, settings: Settings, run_id: str, task: str):
    """Record one row in ``ops.pipeline_runs`` for the wrapped task (success or failure)."""
    ensure_ops_tables(spark, settings)
    rec = RunRecord()
    started = utcnow()
    extra = {"run_id": run_id, "task": task}
    log.info("task started", extra=extra)
    status = "SUCCESS"
    try:
        yield rec
    except Exception as exc:
        status = "FAILED"
        rec.message = f"{type(exc).__name__}: {exc}"[:2000]
        log.error("task failed: %s", rec.message, extra=extra)
        raise
    finally:
        row = [(run_id, task, started, utcnow(), status, rec.rows_in, rec.rows_out, rec.message)]
        spark.createDataFrame(row, PIPELINE_RUNS_SCHEMA).write.format(table_format()).mode(
            "append"
        ).saveAsTable(settings.table("ops", "pipeline_runs"))
        log.info(
            "task finished status=%s rows_in=%s rows_out=%s",
            status,
            rec.rows_in,
            rec.rows_out,
            extra=extra,
        )
