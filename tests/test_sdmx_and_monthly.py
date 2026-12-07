import json
from datetime import date

import pytest

from conftest import land, ts
from lakehouse import fixtures
from lakehouse.bronze import run_bronze
from lakehouse.config import Settings
from lakehouse.ingest import (
    ingest_colcap_monthly,
    ingest_trm,
    main,
    read_state,
)
from lakehouse.quality import run_checks
from lakehouse.silver import run_silver
from lakehouse.sources import sdmx
from lakehouse.storage import LocalStore

TRM_CSV = (
    "DATAFLOW,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE,OBS_STATUS\n"
    "BANREP.CIE:DF_TRM(1.0),D,COP,USD,NR00,A,2024-03-02,3900.10,A\n"
    "BANREP.CIE:DF_TRM(1.0),D,COP,USD,NR00,A,2024-03-03,3900.10,A\n"
    "BANREP.CIE:DF_TRM(1.0),D,COP,EUR,NR00,A,2024-03-03,4200.00,A\n"
    "BANREP.CIE:DF_TRM(1.0),D,COP,USD,NR00,A,2024-03-04,,A\n"
)
COLCAP_CSV = (
    "DATAFLOW,FREQ,UNIT_MEASURE,TIME_PERIOD,OBS_VALUE\n"
    "BANREP.CIE:DF_COLCAP(1.0),M,IX,2024-01,1400.5\n"
    "BANREP.CIE:DF_COLCAP(1.0),M,MPC,2024-01,1.2\n"
    "BANREP.CIE:DF_COLCAP(1.0),M,IX,2024-02,1420.0\n"
)


def test_sdmx_url_and_trm_parsing_by_header_name():
    assert sdmx.flow_url(sdmx.TRM_FLOW, date(2024, 3, 1)).endswith(
        "BANREP.CIE,DF_TRM,1.0/all?startPeriod=2024-03-01"
    )
    rows = sdmx.parse_trm_csv(TRM_CSV)
    assert [r["vigenciadesde"][:10] for r in rows] == ["2024-03-02", "2024-03-03"]
    assert rows[0] == {
        "valor": "3900.10",
        "unidad": "COP",
        "vigenciadesde": "2024-03-02T00:00:00.000",
        "vigenciahasta": "2024-03-02T00:00:00.000",
    }


def test_monthly_colcap_keeps_only_index_level():
    recs = sdmx.parse_colcap_monthly_csv(COLCAP_CSV)
    assert recs == [
        {"period": "2024-01", "value": "1400.5", "unit_measure": "IX"},
        {"period": "2024-02", "value": "1420.0", "unit_measure": "IX"},
    ]


def test_trm_falls_back_to_sdmx_when_primary_fails(tmp_path, monkeypatch):
    from lakehouse.sources import trm as trm_src

    def boom(*a, **k):
        raise RuntimeError("socrata down")

    monkeypatch.setattr(trm_src, "fetch_trm", boom)
    monkeypatch.setattr(sdmx, "fetch_csv", lambda flow, start=None, **k: (TRM_CSV, "http://x"))
    store = LocalStore(tmp_path)
    settings = Settings.from_env(catalog="", landing_root=str(tmp_path))
    state = {}
    assert ingest_trm(store, settings, state, False, ts(1)) == 2
    line = next((tmp_path / "trm").glob("*/*.jsonl")).read_text().splitlines()[0]
    assert json.loads(line)["_source"] == sdmx.TRM_SOURCE
    assert state["trm"]["last_vigenciadesde"] == "2024-03-03"


def test_monthly_landed_only_when_changed(tmp_path):
    store = LocalStore(tmp_path)
    state = {}
    assert ingest_colcap_monthly(store, state, ts(1), text=COLCAP_CSV) == 2
    assert ingest_colcap_monthly(store, state, ts(2), text=COLCAP_CSV) == 0
    revised = COLCAP_CSV.replace("1420.0", "1425.0")
    assert ingest_colcap_monthly(store, state, ts(3), text=revised) == 2


def test_colcap_file_command_converts_xlsx_and_is_idempotent(tmp_path):
    from openpyxl import Workbook

    recs = fixtures.synthetic_colcap(date(2024, 1, 2), date(2024, 1, 31))
    wb = Workbook()
    ws = wb.active
    ws.append(["Fecha", "Valor"])
    for d, v in recs:
        ws.append([d.strftime("%d/%m/%Y"), f"{v:.2f}".replace(".", ",")])
    export = tmp_path / "export.xlsx"
    wb.save(export)
    out = tmp_path / "landing"
    assert main(["colcap-file", str(export), "--local-dir", str(out)]) == 0
    assert main(["colcap-file", str(export), "--local-dir", str(out)]) == 0
    files = list((out / "colcap").glob("ingest_date=*/*.jsonl"))
    assert len(files) == 1
    assert len(files[0].read_text().splitlines()) == len(recs)
    assert read_state(LocalStore(out), "_state/watermarks.json")["colcap"]["last_trade_date"] == (
        recs[-1][0].isoformat()
    )


@pytest.fixture
def monthly_setup(spark, settings, store):
    trm = fixtures.synthetic_trm(date(2021, 12, 1), date(2022, 6, 30))
    daily = fixtures.synthetic_colcap(date(2022, 1, 3), date(2022, 6, 30))
    return trm, daily


def _run(spark, settings, store, trm, daily, noise, ref_text=None):
    land(store, settings, trm, daily, ts(1))
    ingest_colcap_monthly(
        store, {}, ts(1), text=ref_text or fixtures.colcap_monthly_csv(daily, noise=noise)
    )
    run_bronze(spark, settings)
    from lakehouse.gold import run_gold

    run_silver(spark, settings)
    run_gold(spark, settings)


def test_bronze_loads_monthly_sdmx_and_reconciliation_passes(spark, settings, store, monthly_setup):
    _run(spark, settings, store, *monthly_setup, noise=0.0)
    assert spark.table(settings.table("bronze", "colcap_monthly_sdmx")).count() == 6
    res = run_checks(spark, settings, ["gold.market_monthly"], "rec1", date(2022, 7, 1))
    rec = next(r for r in res if r.rule == "reconcile_sdmx_monthly")
    assert rec.passed and rec.failed_count == 0


def test_reconciliation_flags_divergent_months_as_warning(spark, settings, store, monthly_setup):
    _run(spark, settings, store, *monthly_setup, noise=0.10)
    res = run_checks(spark, settings, ["gold.market_monthly"], "rec2", date(2022, 7, 1))
    rec = next(r for r in res if r.rule == "reconcile_sdmx_monthly")
    assert not rec.passed and rec.severity == "warn" and rec.failed_count >= 4
    assert rec.sample_bad_keys[0]["diff_pct"] > 3


def test_reconciliation_skips_without_reference(spark, settings, store, monthly_setup):
    trm, daily = monthly_setup
    land(store, settings, trm, daily, ts(1))
    run_bronze(spark, settings)
    from lakehouse.gold import run_gold

    run_silver(spark, settings)
    run_gold(spark, settings)
    res = run_checks(spark, settings, ["gold.market_monthly"], "rec3", date(2022, 7, 1))
    rec = next(r for r in res if r.rule == "reconcile_sdmx_monthly")
    assert rec.passed
