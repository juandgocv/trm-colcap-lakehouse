"""Landing-zone ingestion: fetch TRM, COLCAP monthly reference and manual COLCAP exports.

Runs outside Databricks (GitHub Actions) because serverless egress may be restricted.

    python -m lakehouse.ingest --target volume                  # production
    python -m lakehouse.ingest --local-dir /tmp/x               # development
    python -m lakehouse.ingest --local-dir /tmp/x --offline-fixtures
    python -m lakehouse.ingest colcap-file path/to/export.xlsx  # convert one manual export

Sources:

* TRM: datos.gov.co (primary) with the BanRep SDMX service as automatic fallback.
* COLCAP daily: manual export only (no free API exists). Files dropped into
  ``colcap/manual/`` of the landing volume, or passed to ``colcap-file``, are parsed (csv or
  xlsx) and written as JSON lines so Auto Loader reads one uniform format.
* COLCAP monthly: BanRep SDMX, used as a reconciliation reference.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from lakehouse import fixtures
from lakehouse.config import (
    COLCAP_LICENSE,
    COLCAP_SOURCE,
    SDMX_LICENSE,
    TRM_LICENSE,
    TRM_SOURCE,
    TRM_URL,
    Settings,
)
from lakehouse.logs import configure_logging
from lakehouse.sources import colcap as colcap_src
from lakehouse.sources import sdmx
from lakehouse.sources import trm as trm_src
from lakehouse.storage import LocalStore, Store, VolumeStore

log = logging.getLogger(__name__)


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ---- state ---------------------------------------------------------------------------------
def read_state(store: Store, key: str) -> dict:
    if not store.exists(key):
        return {}
    return json.loads(store.read_bytes(key).decode("utf-8"))


def write_state(store: Store, key: str, state: dict) -> None:
    store.write_bytes(key, json.dumps(state, indent=2, sort_keys=True).encode("utf-8"))


# ---- landing -------------------------------------------------------------------------------
def enrich(records: list[dict], source: str, url: str, license_: str, now: datetime) -> list[dict]:
    meta = {
        "_source": source,
        "_source_url": url,
        "_extracted_at_utc": now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "_license": license_,
    }
    return [{**r, **meta} for r in records]


def land(store: Store, source_dir: str, records: list[dict], now: datetime) -> str | None:
    """Write one JSON-lines file; returns its relative path (None when there is nothing)."""
    if not records:
        return None
    rel = (
        f"{source_dir}/ingest_date={now.date().isoformat()}/"
        f"{source_dir.split('/')[-1]}_{now.strftime('%Y%m%dT%H%M%S%fZ')}.jsonl"
    )
    body = "\n".join(json.dumps(r, ensure_ascii=False, sort_keys=True) for r in records) + "\n"
    store.write_bytes(rel, body.encode("utf-8"))
    log.info("landed %d records in %s", len(records), rel)
    return rel


# ---- TRM -----------------------------------------------------------------------------------
def ingest_trm(store: Store, settings: Settings, state: dict, full_refresh: bool, now, rows=None):
    """Land TRM rows. Primary: datos.gov.co. Fallback: BanRep SDMX (daily rows)."""
    wm = None if full_refresh else state.get("trm", {}).get("last_vigenciadesde")
    since = date.fromisoformat(wm) if wm else None
    source, url = TRM_SOURCE, TRM_URL
    license_ = TRM_LICENSE
    if rows is None:
        try:
            rows = trm_src.fetch_trm(since, settings.trm_lookback_days)
        except Exception as exc:  # noqa: BLE001
            print(
                f"::warning title=trm-primary::datos.gov.co failed ({type(exc).__name__}: {exc});"
                " using the BanRep SDMX fallback"
            )
            start = sdmx.since_for(since, settings.trm_lookback_days)
            text, url = sdmx.fetch_csv(sdmx.TRM_FLOW, start)
            rows = sdmx.parse_trm_csv(text)
            source, license_ = sdmx.TRM_SOURCE, SDMX_LICENSE
    land(store, "trm", enrich(rows, source, url, license_, now), now)
    if rows:
        last = max(r["vigenciadesde"][:10] for r in rows)
        state["trm"] = {"last_vigenciadesde": max(last, wm or ""), "updated_at": now.isoformat()}
    return len(rows)


# ---- COLCAP monthly reference (SDMX) ---------------------------------------------------------
def ingest_colcap_monthly(store: Store, state: dict, now, text: str | None = None) -> int:
    """Download the monthly COLCAP series; land only when the content changed."""
    url = sdmx.flow_url(sdmx.COLCAP_FLOW)
    if text is None:
        text, url = sdmx.fetch_csv(sdmx.COLCAP_FLOW)
    records = sdmx.parse_colcap_monthly_csv(text)
    digest = hashlib.sha256(json.dumps(records, sort_keys=True).encode()).hexdigest()
    st = state.setdefault("colcap_monthly", {})
    if digest == st.get("digest"):
        log.info("COLCAP monthly reference unchanged")
        return 0
    land(
        store,
        "colcap_monthly",
        enrich(records, sdmx.COLCAP_MONTHLY_SOURCE, url, SDMX_LICENSE, now),
        now,
    )
    st.update({"digest": digest, "updated_at": now.isoformat()})
    return len(records)


# ---- COLCAP daily (manual export) ------------------------------------------------------------
def land_colcap_pairs(
    store: Store, state: dict, pairs, origin: str, now, url: str = COLCAP_SOURCE
) -> int:
    recs = [
        {"trade_date": d.isoformat(), "value": repr(float(v)), "origin": origin} for d, v in pairs
    ]
    land(store, "colcap", enrich(recs, COLCAP_SOURCE, url, COLCAP_LICENSE, now), now)
    if pairs:
        st = state.setdefault("colcap", {})
        st["last_trade_date"] = max(
            max(d for d, _ in pairs).isoformat(), st.get("last_trade_date", "")
        )
    return len(recs)


def land_colcap_file(store: Store, state: dict, name: str, data: bytes, now) -> int:
    """Parse one export (csv/xlsx) and land it. Files already processed (same hash) are skipped."""
    st = state.setdefault("colcap", {})
    done = set(st.get("processed_manual_files", []))
    digest = hashlib.sha256(data).hexdigest()
    if digest in done:
        log.info("COLCAP file %s already processed", name)
        return 0
    pairs = colcap_src.parse_manual_file(name, data)
    n = land_colcap_pairs(store, state, pairs, f"file:{name}", now, url=f"manual:{name}")
    st["processed_manual_files"] = sorted(done | {digest})
    return n


def ingest_colcap_manual(store: Store, settings: Settings, state: dict, now) -> int:
    """Convert every new file found in ``landing/colcap/manual/``."""
    landed = 0
    for rel in store.list_files(settings.manual_colcap_dir):
        name = rel.split("/")[-1]
        try:
            landed += land_colcap_file(store, state, name, store.read_bytes(rel), now)
        except colcap_src.ColcapParseError as exc:
            print(f"::warning title=colcap-file::cannot parse {name}: {exc}")
            log.warning("cannot parse %s: %s", name, exc)
    return landed


def run_ingest(
    store: Store,
    settings: Settings,
    full_refresh: bool = False,
    colcap_mode: str = "file",
    offline_fixtures: bool = False,
    now: datetime | None = None,
) -> dict:
    now = now or _now()
    state = read_state(store, settings.watermark_key)
    counts: dict[str, int] = {}
    if offline_fixtures:
        start, end = date(2022, 1, 3), date(2023, 12, 29)
        counts["trm"] = ingest_trm(
            store, settings, state, full_refresh, now,
            rows=fixtures.synthetic_trm(date(2021, 12, 20), end),
        )  # fmt: skip
        daily = fixtures.synthetic_colcap(start, end)
        counts["colcap"] = land_colcap_pairs(store, state, daily, "fixture", now)
        counts["colcap_monthly"] = ingest_colcap_monthly(
            store, state, now, text=fixtures.colcap_monthly_csv(daily)
        )
    else:
        counts["trm"] = ingest_trm(store, settings, state, full_refresh, now)
        counts["colcap_monthly"] = 0
        try:
            counts["colcap_monthly"] = ingest_colcap_monthly(store, state, now)
        except Exception as exc:  # noqa: BLE001 - reference data is optional
            print(f"::warning title=colcap-monthly::SDMX monthly COLCAP unavailable: {exc}")
        counts["colcap"] = (
            0 if colcap_mode == "skip" else ingest_colcap_manual(store, settings, state, now)
        )
        if (
            colcap_mode != "skip"
            and counts["colcap"] == 0
            and "last_trade_date" not in state.get("colcap", {})
        ):
            print(
                "::warning title=colcap-daily::No daily COLCAP data yet. Export series 2500 from "
                f"{colcap_src.EXPORT_PAGE} and drop it into landing/colcap/manual/."
            )
    write_state(store, settings.watermark_key, state)
    log.info("ingest finished: %s", counts)
    return counts


def build_store(args, settings: Settings) -> Store:
    if args.local_dir:
        return LocalStore(args.local_dir)
    return VolumeStore(settings.landing_root)


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--target", choices=["volume", "local"], default="volume")
    p.add_argument("--local-dir", help="write to a local folder instead of a UC Volume")
    p.add_argument("--full-refresh", action="store_true")
    p.add_argument("--colcap-mode", choices=["file", "skip"], default="file")
    p.add_argument("--offline-fixtures", action="store_true", help="synthetic data, no network")
    p.add_argument("--catalog")
    p.add_argument("--schema-prefix")
    file_cmd = argv[:1] == ["colcap-file"]
    if file_cmd:
        p.add_argument("command")
        p.add_argument("path", help="CSV or XLSX export of SUAMECA series 2500")
    args = p.parse_args(argv)
    configure_logging()
    settings = Settings.from_env(catalog=args.catalog, schema_prefix=args.schema_prefix)
    if args.local_dir is None and args.target == "local":
        p.error("--target local requires --local-dir")
    store = build_store(args, settings)
    if file_cmd:
        state = read_state(store, settings.watermark_key)
        path = Path(args.path)
        n = land_colcap_file(store, state, path.name, path.read_bytes(), _now())
        write_state(store, settings.watermark_key, state)
        print(f"landed {n} COLCAP records from {path.name}")
        return 0
    run_ingest(store, settings, args.full_refresh, args.colcap_mode, args.offline_fixtures)
    return 0


if __name__ == "__main__":
    sys.exit(main())
