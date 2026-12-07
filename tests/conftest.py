"""Shared fixtures. All data is synthetic."""

from __future__ import annotations

import shutil
import uuid
from datetime import date, datetime, timezone

import pytest

from lakehouse import fixtures
from lakehouse.bronze import run_bronze
from lakehouse.config import Settings
from lakehouse.gold import run_gold
from lakehouse.ingest import enrich, ingest_colcap, ingest_trm
from lakehouse.ops import create_schemas, ensure_ops_tables
from lakehouse.silver import run_silver
from lakehouse.spark import get_spark, table_format
from lakehouse.storage import LocalStore


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = get_spark("lakehouse-tests", str(tmp_path_factory.mktemp("warehouse")))
    yield session
    session.stop()


@pytest.fixture
def settings(spark, tmp_path):
    prefix = "t" + uuid.uuid4().hex[:8]
    s = Settings.from_env(catalog="", schema_prefix=prefix, landing_root=str(tmp_path / "landing"))
    create_schemas(spark, s)
    ensure_ops_tables(spark, s)
    yield s
    for layer in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"DROP SCHEMA IF EXISTS {s.schema(layer)} CASCADE")
    shutil.rmtree(s.landing_root, ignore_errors=True)


@pytest.fixture
def store(settings):
    return LocalStore(settings.landing_root)


def ts(day: int, hour: int = 12) -> datetime:
    return datetime(2026, 1, day, hour, 0, 0, tzinfo=timezone.utc)


def land(store, settings, trm_rows=None, colcap_pairs=None, now=None):
    """Land rows through the real ingestion code path (state file included)."""
    from lakehouse.ingest import read_state, write_state

    now = now or ts(1)
    state = read_state(store, settings.watermark_key)
    if trm_rows is not None:
        ingest_trm(store, settings, state, False, now, rows=trm_rows)
    if colcap_pairs is not None:
        ingest_colcap(store, settings, state, "api", False, now, api_pairs=colcap_pairs)
    write_state(store, settings.watermark_key, state)


def trm_row(valor, desde, hasta=None):
    return {
        "valor": valor,
        "unidad": "COP",
        "vigenciadesde": f"{desde}T00:00:00.000",
        "vigenciahasta": f"{hasta or desde}T00:00:00.000",
    }


def build_all(spark, settings, full_refresh=False):
    run_bronze(spark, settings, full_refresh)
    run_silver(spark, settings, full_refresh)
    run_gold(spark, settings, full_refresh)


def make_table(spark, name, rows, schema):
    spark.createDataFrame(rows, schema).write.format(table_format()).mode("overwrite").saveAsTable(
        name
    )


__all__ = ["enrich", "fixtures", "date"]
