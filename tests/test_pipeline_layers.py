"""Bronze idempotency, silver dedupe/expansion/flags, gold correctness and incrementality."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from conftest import build_all, land, trm_row, ts
from lakehouse import fixtures
from lakehouse.bronze import run_bronze
from lakehouse.config import Settings
from lakehouse.gold import compute_features
from lakehouse.ops import create_schemas, ensure_ops_tables
from lakehouse.silver import run_silver
from lakehouse.storage import LocalStore


# ---- bronze -------------------------------------------------------------------------------
def test_bronze_is_idempotent_for_same_and_relanded_files(spark, settings, store):
    trm = fixtures.synthetic_trm(date(2023, 1, 2), date(2023, 2, 28))
    col = fixtures.synthetic_colcap(date(2023, 1, 2), date(2023, 2, 28))
    land(store, settings, trm, col, ts(1))
    rin, rout = run_bronze(spark, settings)
    n_trm = spark.table(settings.table("bronze", "trm_raw")).count()
    n_col = spark.table(settings.table("bronze", "colcap_raw")).count()
    assert n_trm == len(trm) and n_col == len(col) and rout == rin
    # same files again
    _, again = run_bronze(spark, settings)
    assert again == 0
    # same data landed again as a new file (new extraction timestamp)
    land(store, settings, trm, col, ts(2))
    run_bronze(spark, settings)
    assert spark.table(settings.table("bronze", "trm_raw")).count() == n_trm
    assert spark.table(settings.table("bronze", "colcap_raw")).count() == n_col
    row = spark.table(settings.table("bronze", "trm_raw")).first()
    assert row["_record_hash"] and row["_source_file"] and row["_ingested_at"]


# ---- silver -------------------------------------------------------------------------------
def test_weekend_validity_row_expands_to_monday(spark, settings, store):
    land(store, settings, [trm_row("4000.50", "2023-03-04", "2023-03-06")], [], ts(1))
    land(store, settings, None, [(date(2023, 3, 6), 1400.0)], ts(1))
    run_bronze(spark, settings)
    run_silver(spark, settings)
    rows = {r["rate_date"]: r for r in spark.table(settings.table("silver", "trm_daily")).collect()}
    assert sorted(rows) == [date(2023, 3, 4), date(2023, 3, 5), date(2023, 3, 6)]
    assert [rows[d]["is_business_day"] for d in sorted(rows)] == [False, False, True]
    assert all(r["trm"] == 4000.50 and r["valid_to"] == date(2023, 3, 6) for r in rows.values())


def test_silver_keeps_latest_extraction_for_revised_rate(spark, settings, store):
    land(store, settings, [trm_row("4000.00", "2023-03-07")], [(date(2023, 3, 7), 1400.0)], ts(1))
    run_bronze(spark, settings)
    run_silver(spark, settings)
    land(store, settings, [trm_row("4010.00", "2023-03-07")], None, ts(2))
    run_bronze(spark, settings)
    run_silver(spark, settings)
    silver = spark.table(settings.table("silver", "trm_daily")).collect()
    assert len(silver) == 1 and silver[0]["trm"] == 4010.00
    assert spark.table(settings.table("bronze", "trm_raw")).count() == 2  # history preserved


def test_market_flags_holiday_missing_and_ffill_policy(spark, settings, store):
    # 2023-05-01 is a Colombian public holiday (Labour Day); 2023-04-27 has no COLCAP row.
    trm = [
        trm_row("4400.00", "2023-04-25", "2023-04-26"),
        trm_row("4410.00", "2023-04-27", "2023-04-30"),
    ]
    col = [(date(2023, 4, 26), 1300.0), (date(2023, 4, 28), 1310.0),
           (date(2023, 5, 1), 1311.0), (date(2023, 5, 2), 1320.0)]  # fmt: skip
    land(store, settings, trm, col, ts(1))
    run_bronze(spark, settings)
    run_silver(spark, settings)
    m = {
        r["trade_date"]: r for r in spark.table(settings.table("silver", "market_daily")).collect()
    }
    assert m[date(2023, 4, 27)]["colcap_missing"] is True
    assert m[date(2023, 5, 1)]["is_col_holiday"] is True
    assert m[date(2023, 5, 1)]["is_business_day"] is False
    assert m[date(2023, 4, 28)]["colcap_missing"] is False
    # TRM policy: raw column keeps the gap, ffill column fills it and says so
    assert m[date(2023, 5, 1)]["trm_missing"] is True and m[date(2023, 5, 1)]["trm"] is None
    assert m[date(2023, 5, 1)]["trm_ffill"] == 4410.00
    assert m[date(2023, 5, 1)]["trm_is_filled"] is True
    assert m[date(2023, 4, 28)]["trm_is_filled"] is False


def test_silver_incremental_matches_full(spark, settings, store, tmp_path):
    t1 = fixtures.synthetic_trm(date(2022, 6, 1), date(2022, 9, 30))
    c1 = fixtures.synthetic_colcap(date(2022, 7, 1), date(2022, 9, 30))
    t2 = fixtures.synthetic_trm(date(2022, 6, 1), date(2022, 12, 30))
    c2 = fixtures.synthetic_colcap(date(2022, 7, 1), date(2022, 12, 30))
    land(store, settings, t1, c1, ts(1))
    run_bronze(spark, settings)
    run_silver(spark, settings)
    land(store, settings, t2, c2, ts(2))  # re-lands history plus new rows
    run_bronze(spark, settings)
    run_silver(spark, settings)

    full = Settings.from_env(catalog="", schema_prefix=settings.schema_prefix + "f",
                             landing_root=str(tmp_path / "full"))  # fmt: skip
    create_schemas(spark, full)
    ensure_ops_tables(spark, full)
    fstore = LocalStore(full.landing_root)
    land(fstore, full, t2, c2, ts(2))
    run_bronze(spark, full)
    run_silver(spark, full)
    for name in ("trm_daily", "colcap_daily", "market_daily"):
        cols = [
            c for c in spark.table(settings.table("silver", name)).columns if not c.startswith("_")
        ]
        a = spark.table(settings.table("silver", name)).select(*cols).orderBy(cols[0]).toPandas()
        b = spark.table(full.table("silver", name)).select(*cols).orderBy(cols[0]).toPandas()
        pd.testing.assert_frame_equal(a, b, check_dtype=False)
    for layer in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"DROP SCHEMA IF EXISTS {full.schema(layer)} CASCADE")


# ---- gold ---------------------------------------------------------------------------------
def reference_features(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame({"trade_date": df["trade_date"]})
    c, t = df["colcap_close"], df["trm"]
    out["colcap_ret"] = c.pct_change()
    out["colcap_log_ret"] = np.log(c / c.shift(1))
    out["trm_ret"] = t.pct_change()
    out["trm_log_ret"] = np.log(t / t.shift(1))
    ann = np.sqrt(252)
    for n in (5, 21, 63):
        out[f"colcap_vol_{n}"] = out["colcap_log_ret"].rolling(n, min_periods=n).std() * ann
    out["trm_vol_21"] = out["trm_log_ret"].rolling(21, min_periods=21).std() * ann
    out["ret_corr_63"] = out["colcap_log_ret"].rolling(63, min_periods=63).corr(out["trm_log_ret"])
    for k in range(1, 6):
        out[f"colcap_log_ret_lag{k}"] = out["colcap_log_ret"].shift(k)
        out[f"trm_log_ret_lag{k}"] = out["trm_log_ret"].shift(k)
        out[f"colcap_vol_21_lag{k}"] = out["colcap_vol_21"].shift(k)
    out["day_of_week"] = pd.to_datetime(out["trade_date"]).dt.dayofweek + 1
    out["month"] = pd.to_datetime(out["trade_date"]).dt.month
    return out


def test_gold_features_match_pandas_reference(spark):
    col = fixtures.synthetic_colcap(date(2022, 1, 3), date(2022, 12, 30), seed=3)
    trm = fixtures.synthetic_colcap(date(2022, 1, 3), date(2022, 12, 30), seed=5)
    rows = [(d, c, t[1] * 2.5, False) for (d, c), t in zip(col, trm, strict=True)]
    df = spark.createDataFrame(
        rows, "trade_date date, colcap_close double, trm double, trm_is_filled boolean"
    )
    got = compute_features(df).orderBy("trade_date").toPandas()
    ref = reference_features(pd.DataFrame(rows, columns=["trade_date", "colcap_close", "trm", "f"]))
    assert len(got) == len(ref)
    for column in ref.columns:
        if column == "trade_date":
            continue
        np.testing.assert_allclose(
            got[column].astype(float).to_numpy(), ref[column].astype(float).to_numpy(),
            rtol=1e-9, atol=1e-12, equal_nan=True, err_msg=column,
        )  # fmt: skip
    # completeness flags line up with the first fully observable row
    first_complete = got.index[got["is_complete_window"]].min()
    # index 0 has no return; 63 returns are first available at index 63 (the binding window)
    assert first_complete == 63
    assert not got.loc[: first_complete - 1, "is_complete_window"].any()
    assert got["day_of_week"].between(1, 5).all()


def test_gold_incremental_equals_full_recompute(spark, settings, store, tmp_path):
    t1 = fixtures.synthetic_trm(date(2021, 12, 1), date(2022, 8, 31))
    c1 = fixtures.synthetic_colcap(date(2022, 1, 3), date(2022, 8, 31))
    t2 = fixtures.synthetic_trm(date(2021, 12, 1), date(2022, 12, 30))
    c2 = fixtures.synthetic_colcap(date(2022, 1, 3), date(2022, 12, 30))
    land(store, settings, t1, c1, ts(1))
    build_all(spark, settings)
    land(store, settings, t2, c2, ts(2))
    build_all(spark, settings)

    full = Settings.from_env(catalog="", schema_prefix=settings.schema_prefix + "g",
                             landing_root=str(tmp_path / "full"))  # fmt: skip
    create_schemas(spark, full)
    ensure_ops_tables(spark, full)
    land(LocalStore(full.landing_root), full, t2, c2, ts(2))
    build_all(spark, full)

    def load(s):
        df = spark.table(s.table("gold", "market_features"))
        cols = [c for c in df.columns if not c.startswith("_")]
        return df.select(*cols).orderBy("trade_date").toPandas()

    a, b = load(settings), load(full)
    assert len(a) == len(b) > 200
    pd.testing.assert_frame_equal(a, b, check_dtype=False, rtol=1e-9)
    # view only exposes complete rows, and monthly summary is populated
    view = spark.table(settings.table("gold", "v_thesis_dataset"))
    assert view.count() == int(a["is_complete_window"].sum()) > 0
    monthly = spark.table(settings.table("gold", "market_monthly"))
    assert monthly.filter(F.col("colcap_month_return").isNotNull()).count() >= 10
    for layer in ("bronze", "silver", "gold", "ops"):
        spark.sql(f"DROP SCHEMA IF EXISTS {full.schema(layer)} CASCADE")
