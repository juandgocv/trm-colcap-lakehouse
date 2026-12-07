from datetime import date

import pytest

from conftest import make_table
from lakehouse.calendar import business_days
from lakehouse.quality import (
    PipelineDataQualityError,
    evaluate,
    missing_business_runs,
    run_checks,
)

SCHEMA = "rate_date date, trm double"


def rules(*rule_list, key=("rate_date",)):
    return {
        "groups": {"silver": ["silver.trm_daily"]},
        "tables": {"silver.trm_daily": {"key": list(key), "rules": list(rule_list)}},
    }


def load(spark, settings, rows):
    make_table(spark, settings.table("silver", "trm_daily"), rows, SCHEMA)


def good_rows(n=30):
    return [
        (d, 4000.0 + i) for i, d in enumerate(business_days(date(2024, 1, 2), date(2024, 3, 1)))
    ][:n]


def test_clean_table_passes_and_results_are_persisted(spark, settings):
    load(spark, settings, good_rows())
    r = rules(
        {"name": "nn", "type": "not_null", "columns": ["rate_date", "trm"], "severity": "error"},
        {
            "name": "rng",
            "type": "range",
            "column": "trm",
            "min": 500,
            "max": 10000,
            "severity": "error",
        },
        {"name": "uq", "type": "unique", "columns": ["rate_date"], "severity": "error"},
    )
    res = run_checks(spark, settings, "silver", "run1", date(2024, 3, 4), rules=r)
    assert all(x.passed for x in res)
    stored = spark.table(settings.table("ops", "dq_results")).filter("run_id = 'run1'").collect()
    assert len(stored) == 3 and all(s["passed"] for s in stored)


def test_null_is_caught_and_raises(spark, settings):
    load(spark, settings, [*good_rows(), (date(2024, 3, 4), None)])
    r = rules({"name": "nn", "type": "not_null", "columns": ["trm"], "severity": "error"})
    with pytest.raises(PipelineDataQualityError):
        run_checks(spark, settings, "silver", "run2", date(2024, 3, 5), rules=r)
    stored = spark.table(settings.table("ops", "dq_results")).filter("run_id = 'run2'").first()
    assert stored["passed"] is False and stored["failed_count"] == 1
    assert "2024-03-04" in stored["sample_bad_keys"]


def test_out_of_range_caught(spark, settings):
    load(spark, settings, [*good_rows(), (date(2024, 3, 4), 40000.0), (date(2024, 3, 5), 12.0)])
    r = rules(
        {
            "name": "rng",
            "type": "range",
            "column": "trm",
            "min": 500,
            "max": 10000,
            "severity": "error",
        }
    )
    with pytest.raises(PipelineDataQualityError):
        run_checks(spark, settings, "silver", "run3", date(2024, 3, 6), rules=r)
    res = run_checks(
        spark, settings, "silver", "run3b", date(2024, 3, 6), rules=r, raise_on_error=False
    )
    assert res[0].failed_count == 2


def test_duplicate_keys_caught(spark, settings):
    load(spark, settings, [*good_rows(), good_rows()[0]])
    r = rules({"name": "uq", "type": "unique", "columns": ["rate_date"], "severity": "error"})
    with pytest.raises(PipelineDataQualityError):
        run_checks(spark, settings, "silver", "run4", date(2024, 3, 6), rules=r)


def test_gap_detection_uses_business_calendar(spark, settings):
    rows = good_rows()
    # drop 7 consecutive business days in the middle (a long outage)
    missing = [d for d, _ in rows[8:15]]
    load(spark, settings, [x for x in rows if x[0] not in missing])
    rule = {"name": "gap", "type": "max_gap", "date_column": "rate_date",
            "max_business_days": 5, "severity": "error"}  # fmt: skip
    with pytest.raises(PipelineDataQualityError):
        run_checks(spark, settings, "silver", "run5", date(2024, 3, 6), rules=rules(rule))
    ok = dict(rule, max_business_days=7)
    run_checks(spark, settings, "silver", "run5b", date(2024, 3, 6), rules=rules(ok))


def test_weekends_and_holidays_are_not_gaps():
    # 2024-03-25..2024-03-29 contains Holy Thursday and Good Friday (Colombian holidays)
    present = [d for d in business_days(date(2024, 3, 18), date(2024, 4, 5))]
    assert missing_business_runs(present) == []
    assert date(2024, 3, 28) not in present and date(2024, 3, 29) not in present


def test_freshness_warn_does_not_raise_but_is_recorded(spark, settings):
    load(spark, settings, good_rows())
    rule = {"name": "fresh", "type": "freshness", "date_column": "rate_date",
            "max_business_days": 3, "severity": "warn"}  # fmt: skip
    res = run_checks(spark, settings, "silver", "run6", date(2024, 6, 1), rules=rules(rule))
    assert res[0].passed is False and res[0].severity == "warn" and res[0].failed_count > 3
    fresh = run_checks(spark, settings, "silver", "run6b", date(2024, 2, 14), rules=rules(rule))
    assert fresh[0].passed


def test_return_bound_severity_is_configurable(spark, settings):
    make_table(spark, settings.table("silver", "trm_daily"),
               [(date(2024, 1, 2), 0.01), (date(2024, 1, 3), 0.4)], SCHEMA)  # fmt: skip
    base = {"name": "rb", "type": "return_bound", "column": "trm", "max_abs": 0.25}
    warn = run_checks(spark, settings, "silver", "r7", date(2024, 1, 4),
                      rules=rules({**base, "severity": "warn"}))  # fmt: skip
    assert not warn[0].passed
    with pytest.raises(PipelineDataQualityError):
        run_checks(spark, settings, "silver", "r7b", date(2024, 1, 4),
                   rules=rules({**base, "severity": "error"}))  # fmt: skip


def test_unknown_rule_type_is_rejected(spark, settings):
    load(spark, settings, good_rows())
    df = spark.table(settings.table("silver", "trm_daily"))
    with pytest.raises(ValueError):
        evaluate(df, "t", {}, {"name": "x", "type": "nope"}, date(2024, 1, 1))


def test_shipped_rules_file_is_consistent(settings):
    from lakehouse.quality import load_rules

    cfg = load_rules(settings.dq_rules_path)
    for tables in cfg["groups"].values():
        for t in tables:
            assert t in cfg["tables"]
    for t in cfg["tables"].values():
        for rule in t["rules"]:
            assert rule["severity"] in ("error", "warn")


def test_known_source_gap_is_tolerated_but_new_gaps_fail():
    from datetime import date

    # Business days 2024-01-02..2024-01-31 with a hole from 2024-01-08 to 2024-01-19 (10 bdays).
    import pandas as pd

    from lakehouse.quality import _max_gap

    days = [d.date() for d in pd.bdate_range("2024-01-02", "2024-01-31")]
    kept = [d for d in days if not (date(2024, 1, 8) <= d <= date(2024, 1, 19))]
    rule = {"date_column": "d", "max_business_days": 5}
    import lakehouse.quality as q

    orig = q._dates
    q._dates = lambda df, col: kept
    try:
        failed, _ = _max_gap(None, rule, None)
        assert failed > 0
        rule["known_gaps"] = [{"start": "2024-01-08", "end": "2024-01-19"}]
        failed, _ = _max_gap(None, rule, None)
        assert failed == 0
    finally:
        q._dates = orig
