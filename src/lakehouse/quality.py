"""Rule-driven data quality checks implemented with Spark.

Every rule result is appended to ``ops.dq_results``. After all rules of a group have run, any
failed rule with severity ``error`` raises :class:`PipelineDataQualityError`, which stops the
job before downstream layers are built.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date

import yaml
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from lakehouse.calendar import business_days, business_days_between
from lakehouse.config import Settings
from lakehouse.ops import DQ_RESULTS_SCHEMA, ensure_ops_tables, utcnow
from lakehouse.spark import table_format

log = logging.getLogger(__name__)
SAMPLE_SIZE = 10


class PipelineDataQualityError(Exception):
    """Raised when at least one error-severity rule fails."""


@dataclass
class CheckResult:
    table_name: str
    rule: str
    severity: str
    passed: bool
    failed_count: int
    sample_bad_keys: list = field(default_factory=list)


def load_rules(path: str) -> dict:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _sample(df: DataFrame, cols: list[str]) -> list[dict]:
    return [r.asDict() for r in df.select(*cols).limit(SAMPLE_SIZE).collect()]


# ---- rule implementations (each returns (failed_count, sample)) ----------------------------
def _not_null(df, rule, key):
    cond = F.lit(False)
    for c in rule["columns"]:
        cond = cond | F.col(c).isNull()
    bad = df.filter(cond)
    return bad.count(), _sample(bad, key)


def _range(df, rule, key):
    c = F.col(rule["column"])
    bad = df.filter(c.isNotNull() & ((c < F.lit(rule["min"])) | (c > F.lit(rule["max"]))))
    return bad.count(), _sample(bad, [*key, rule["column"]])


def _return_bound(df, rule, key):
    c = F.col(rule["column"])
    bad = df.filter(c.isNotNull() & (F.abs(c) >= F.lit(rule["max_abs"])))
    return bad.count(), _sample(bad, [*key, rule["column"]])


def _unique(df, rule, key):
    dup = df.groupBy(*rule["columns"]).count().filter("count > 1")
    return dup.count(), _sample(dup, rule["columns"])


def _min_rows(df, rule, key):
    n = df.count()
    return (0 if n >= rule["min"] else rule["min"] - n), [{"rows": n}]


def _dates(df, col) -> list[date]:
    return sorted(r[0] for r in df.select(col).where(F.col(col).isNotNull()).distinct().collect())


def missing_business_runs(present: list[date]) -> list[list[date]]:
    """Runs of consecutive missing business days between the first and last present date."""
    if len(present) < 2:
        return []
    have = set(present)
    runs, cur = [], []
    for d in business_days(present[0], present[-1]):
        if d in have:
            if cur:
                runs.append(cur)
                cur = []
        else:
            cur.append(d)
    if cur:
        runs.append(cur)
    return runs


def _max_gap(df, rule, key):
    runs = missing_business_runs(_dates(df, rule["date_column"]))
    # Documented source gaps (see conf/dq_rules.yml) are tolerated; any new gap still fails.
    known = [
        (date.fromisoformat(str(k["start"])), date.fromisoformat(str(k["end"])))
        for k in rule.get("known_gaps", [])
    ]
    bad = [
        r
        for r in runs
        if len(r) > rule["max_business_days"]
        and not any(a <= r[0] and r[-1] <= b for a, b in known)
    ]
    return sum(len(r) for r in bad), [
        {"gap_start": r[0].isoformat(), "business_days": len(r)} for r in bad[:SAMPLE_SIZE]
    ]


def _freshness(df, rule, key, today: date):
    dates = _dates(df, rule["date_column"])
    if not dates:
        return 1, [{"latest": None}]
    lag = business_days_between(dates[-1], today)
    sample = [{"latest": dates[-1].isoformat(), "business_days_behind": lag}]
    return (lag if lag > rule["max_business_days"] else 0), sample


def _reconcile_monthly(df, rule, key, ctx):
    """Compare monthly closes derived from the daily series with the BanRep SDMX monthly index.

    Only complete months present in both are compared. Missing reference data is not a failure.
    The SDMX monthly level may be a month-end value or a monthly average (not documented), which
    is why the tolerance is configurable and the default severity is ``warn``.
    """
    spark, settings = ctx
    ref_name = settings.resolve(rule["reference_table"])
    if not spark.catalog.tableExists(ref_name):
        return 0, [{"skipped": "reference table not found"}]
    w = Window.partitionBy("period").orderBy(
        F.col("_extracted_at_utc").desc_nulls_last(), F.col("_ingested_at").desc_nulls_last()
    )
    ref = (
        spark.table(ref_name)
        .withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .select(
            F.concat(F.col("period"), F.lit("-01")).try_cast("date").alias("_month"),
            F.col("value").try_cast("double").alias("_ref"),
        )
    )
    mine = df.filter(F.col(rule["complete_column"])) if rule.get("complete_column") else df
    joined = mine.select(
        F.col(rule["month_column"]).alias("_month"), F.col(rule["value_column"]).alias("_mine")
    ).join(ref, "_month", "inner")
    total = joined.count()
    if total == 0:
        return 0, [{"skipped": "no overlapping months"}]
    bad = joined.withColumn("_pct", F.abs(F.col("_mine") - F.col("_ref")) / F.col("_ref") * 100)
    bad = bad.filter(F.col("_pct") > F.lit(rule["tolerance_pct"])).orderBy("_month")
    sample = [
        {"month": r["_month"].isoformat(), "daily_based": r["_mine"], "sdmx": r["_ref"],
         "diff_pct": round(r["_pct"], 3)}
        for r in bad.limit(SAMPLE_SIZE).collect()
    ]  # fmt: skip
    return bad.count(), sample


RULES = {
    "not_null": _not_null,
    "range": _range,
    "return_bound": _return_bound,
    "unique": _unique,
    "min_rows": _min_rows,
    "max_gap": _max_gap,
}


def evaluate(
    df: DataFrame, table: str, cfg: dict, rule: dict, today: date, ctx=None
) -> CheckResult:
    key = cfg.get("key", [])
    rtype = rule["type"]
    if rtype == "freshness":
        failed, sample = _freshness(df, rule, key, today)
    elif rtype == "reconcile_monthly":
        failed, sample = _reconcile_monthly(df, rule, key, ctx)
    elif rtype in RULES:
        failed, sample = RULES[rtype](df, rule, key)
    else:
        raise ValueError(f"Unknown DQ rule type {rtype!r} in {table}")
    return CheckResult(
        table, rule["name"], rule.get("severity", "error"), failed == 0, int(failed), sample
    )


def run_checks(
    spark,
    settings: Settings,
    group: str | list[str],
    run_id: str,
    today: date | None = None,
    rules: dict | None = None,
    raise_on_error: bool = True,
) -> list[CheckResult]:
    """Run all rules for a group name (``silver``/``gold``) or an explicit list of tables."""
    rules = rules or load_rules(settings.dq_rules_path)
    tables = rules["groups"][group] if isinstance(group, str) else group
    today = today or (utcnow().date())
    results: list[CheckResult] = []
    for t in tables:
        cfg = rules["tables"][t]
        df = spark.table(settings.resolve(t))
        for rule in cfg["rules"]:
            res = evaluate(df, t, cfg, rule, today, (spark, settings))
            results.append(res)
            level = (
                logging.INFO
                if res.passed
                else (logging.ERROR if res.severity == "error" else logging.WARNING)
            )
            log.log(level, "dq %s %s passed=%s failed=%d", t, rule["name"], res.passed,
                    res.failed_count)  # fmt: skip
    _persist(spark, settings, run_id, results)
    failures = [r for r in results if not r.passed and r.severity == "error"]
    if failures and raise_on_error:
        names = ", ".join(f"{r.table_name}:{r.rule}" for r in failures)
        raise PipelineDataQualityError(f"{len(failures)} error-severity rule(s) failed: {names}")
    return results


def _persist(spark, settings: Settings, run_id: str, results: list[CheckResult]) -> None:
    ensure_ops_tables(spark, settings)
    now = utcnow()
    rows = [
        (
            run_id,
            r.table_name,
            r.rule,
            r.severity,
            r.passed,
            r.failed_count,
            json.dumps(r.sample_bad_keys, default=str),
            now,
        )
        for r in results
    ]
    spark.createDataFrame(rows, DQ_RESULTS_SCHEMA).write.format(table_format()).mode(
        "append"
    ).saveAsTable(settings.table("ops", "dq_results"))


__all__ = ["CheckResult", "PipelineDataQualityError", "run_checks"]
