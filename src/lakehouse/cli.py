"""Task entry points for Databricks jobs plus a local end-to-end runner.

lakehouse-task bronze --catalog workspace --schema-prefix trm_colcap --run-id 123
python -m lakehouse.cli run-local --local-dir /tmp/lakehouse_e2e --offline-fixtures
"""

from __future__ import annotations

import argparse
import logging
import sys

from lakehouse.bronze import run_bronze
from lakehouse.config import Settings
from lakehouse.gold import run_gold
from lakehouse.ops import (
    configure_logging,
    create_landing_volume,
    create_schemas,
    ensure_ops_tables,
    new_run_id,
    run_log,
)
from lakehouse.quality import run_checks
from lakehouse.silver import run_silver

log = logging.getLogger(__name__)
TASKS = ["setup", "bronze", "silver", "dq_silver", "gold", "dq_gold"]


def _bool(value: str) -> bool:
    return str(value).strip().lower() in ("1", "true", "yes", "y")


def run_task(spark, settings: Settings, task: str, run_id: str, full_refresh: bool = False):
    if task == "setup":
        create_schemas(spark, settings)
        create_landing_volume(spark, settings)
        ensure_ops_tables(spark, settings)
        return
    with run_log(spark, settings, run_id, task) as rec:
        if task == "bronze":
            rec.rows_in, rec.rows_out = run_bronze(spark, settings, full_refresh)
        elif task == "silver":
            rec.rows_in, rec.rows_out = run_silver(spark, settings, full_refresh)
        elif task == "gold":
            rec.rows_in, rec.rows_out = run_gold(spark, settings, full_refresh)
        elif task in ("dq_silver", "dq_gold"):
            results = run_checks(spark, settings, task.split("_", 1)[1], run_id)
            rec.rows_in = len(results)
            rec.rows_out = sum(1 for r in results if r.passed)
        else:
            raise ValueError(f"unknown task {task}")


def run_local(local_dir: str, offline_fixtures: bool, full_refresh: bool = False) -> None:
    from lakehouse.ingest import run_ingest
    from lakehouse.spark import get_spark
    from lakehouse.storage import LocalStore

    settings = Settings.from_env(catalog="", landing_root=local_dir)
    run_ingest(LocalStore(local_dir), settings, full_refresh, "file", offline_fixtures)
    spark = get_spark()
    run_id = new_run_id()
    for task in TASKS:
        run_task(spark, settings, task, run_id, full_refresh)
    spark.table(settings.table("ops", "pipeline_runs")).show(truncate=False)
    spark.table(settings.table("ops", "dq_results")).select(
        "table_name", "rule", "severity", "passed", "failed_count"
    ).show(50, truncate=False)
    spark.table(settings.table("gold", "v_thesis_dataset")).select(
        "trade_date", "colcap_close", "trm", "colcap_vol_21", "ret_corr_63"
    ).orderBy("trade_date").show(5)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="lakehouse-task")
    sub = p.add_subparsers(dest="cmd", required=True)
    for t in TASKS:
        sp = sub.add_parser(t)
        sp.add_argument("--catalog")
        sp.add_argument("--schema-prefix")
        sp.add_argument("--landing-root")
        sp.add_argument("--dq-rules")
        sp.add_argument("--run-id")
        sp.add_argument("--full-refresh", default="false", type=_bool)
    rl = sub.add_parser("run-local")
    rl.add_argument("--local-dir", required=True)
    rl.add_argument("--offline-fixtures", action="store_true")
    rl.add_argument("--full-refresh", action="store_true")
    args = p.parse_args(argv)
    configure_logging()
    if args.cmd == "run-local":
        run_local(args.local_dir, args.offline_fixtures, args.full_refresh)
        return 0
    from lakehouse.spark import get_spark

    settings = Settings.from_env(
        catalog=args.catalog,
        schema_prefix=args.schema_prefix,
        landing_root=args.landing_root,
        dq_rules_path=args.dq_rules,
    )
    run_task(get_spark(), settings, args.cmd, args.run_id or new_run_id(), args.full_refresh)
    return 0


if __name__ == "__main__":
    sys.exit(main())
