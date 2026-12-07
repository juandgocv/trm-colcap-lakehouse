"""Landing-zone ingestion: fetch TRM and COLCAP and write JSON-lines files.

Runs outside Databricks (GitHub Actions) because serverless egress may be restricted.

    python -m lakehouse.ingest --target volume            # production
    python -m lakehouse.ingest --local-dir /tmp/x          # development
    python -m lakehouse.ingest --local-dir /tmp/x --offline-fixtures
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
from datetime import date, datetime, timezone

from lakehouse import fixtures
from lakehouse.config import (
    COLCAP_LICENSE,
    COLCAP_SOURCE,
    TRM_LICENSE,
    TRM_SOURCE,
    TRM_URL,
    Settings,
)
from lakehouse.ops import configure_logging
from lakehouse.sources import colcap as colcap_src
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


def _colcap_records(pairs, origin: str) -> list[dict]:
    return [
        {"trade_date": d.isoformat(), "value": repr(float(v)), "origin": origin} for d, v in pairs
    ]


# ---- per-source runs -----------------------------------------------------------------------
def ingest_trm(store: Store, settings: Settings, state: dict, full_refresh: bool, now, rows=None):
    wm = None if full_refresh else state.get("trm", {}).get("last_vigenciadesde")
    since = date.fromisoformat(wm) if wm else None
    if rows is None:
        rows = trm_src.fetch_trm(since, settings.trm_lookback_days)
    land(store, "trm", enrich(rows, TRM_SOURCE, TRM_URL, TRM_LICENSE, now), now)
    if rows:
        last = max(r["vigenciadesde"][:10] for r in rows)
        state["trm"] = {"last_vigenciadesde": max(last, wm or ""), "updated_at": now.isoformat()}
    return len(rows)


def ingest_colcap(
    store: Store,
    settings: Settings,
    state: dict,
    mode: str,
    full_refresh: bool,
    now,
    api_pairs=None,
):
    """COLCAP via the API (manual files are handled by ``ingest_colcap_manual``)."""
    st = state.setdefault("colcap", {})
    landed = 0
    api_url = os.environ.get("COLCAP_API_URL") or colcap_src.DEFAULT_API_URL
    if mode in ("auto", "api"):
        wm = None if full_refresh else st.get("last_trade_date")
        since = colcap_src.api_window_start(
            date.fromisoformat(wm) if wm else None, settings.colcap_lookback_days
        )
        try:
            pairs = api_pairs if api_pairs is not None else colcap_src.fetch_colcap_api(since)
            recs = enrich(
                _colcap_records(pairs, "api"), COLCAP_SOURCE, api_url, COLCAP_LICENSE, now
            )
            land(store, "colcap", recs, now)
            landed += len(recs)
            if pairs:
                st["last_trade_date"] = max(max(d for d, _ in pairs).isoformat(), wm or "")
        except Exception as exc:  # noqa: BLE001
            if mode == "api":
                raise
            print(
                f"::warning title=colcap-api::COLCAP API failed ({type(exc).__name__}: {exc}); "
                "falling back to manual files"
            )
            log.warning("COLCAP API failed: %s", exc)
    return landed


def ingest_colcap_manual(store: Store, settings: Settings, state: dict, now) -> int:
    st = state.setdefault("colcap", {})
    done = set(st.get("processed_manual_files", []))
    landed = 0
    for rel in store.list_files(settings.manual_colcap_dir):
        data = store.read_bytes(rel)
        digest = hashlib.sha256(data).hexdigest()
        if digest in done:
            continue
        name = rel.split("/")[-1]
        try:
            pairs = colcap_src.parse_manual_file(name, data)
        except colcap_src.ColcapParseError as exc:
            print(f"::warning title=colcap-file::cannot parse {name}: {exc}")
            log.warning("cannot parse %s: %s", name, exc)
            continue
        recs = enrich(
            _colcap_records(pairs, f"file:{name}"),
            COLCAP_SOURCE,
            f"manual:{name}",
            COLCAP_LICENSE,
            now,
        )
        land(store, "colcap", recs, now)
        landed += len(recs)
        done.add(digest)
        if pairs:
            st["last_trade_date"] = max(
                max(d for d, _ in pairs).isoformat(), st.get("last_trade_date", "")
            )
    st["processed_manual_files"] = sorted(done)
    return landed


def run_ingest(
    store: Store,
    settings: Settings,
    full_refresh: bool = False,
    colcap_mode: str = "auto",
    offline_fixtures: bool = False,
    now: datetime | None = None,
) -> dict:
    now = now or _now()
    state = read_state(store, settings.watermark_key)
    counts = {}
    if offline_fixtures:
        start, end = date(2022, 1, 3), date(2023, 12, 29)
        counts["trm"] = ingest_trm(
            store,
            settings,
            state,
            full_refresh,
            now,
            rows=fixtures.synthetic_trm(date(2021, 12, 20), end),
        )
        counts["colcap"] = ingest_colcap(
            store,
            settings,
            state,
            "api",
            full_refresh,
            now,
            api_pairs=fixtures.synthetic_colcap(start, end),
        )
    else:
        counts["trm"] = ingest_trm(store, settings, state, full_refresh, now)
        counts["colcap"] = (
            0
            if colcap_mode == "skip"
            else ingest_colcap(store, settings, state, colcap_mode, full_refresh, now)
        )
    if colcap_mode in ("auto", "file") and not offline_fixtures:
        counts["colcap"] += ingest_colcap_manual(store, settings, state, now)
    write_state(store, settings.watermark_key, state)
    log.info("ingest finished: %s", counts)
    return counts


def build_store(args, settings: Settings) -> Store:
    if args.local_dir:
        return LocalStore(args.local_dir)
    return VolumeStore(settings.landing_root)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--target", choices=["volume", "local"], default="volume")
    p.add_argument("--local-dir", help="write to a local folder instead of a UC Volume")
    p.add_argument("--full-refresh", action="store_true")
    p.add_argument("--colcap-mode", choices=["auto", "api", "file", "skip"], default="auto")
    p.add_argument("--offline-fixtures", action="store_true", help="use synthetic data, no network")
    p.add_argument("--catalog")
    p.add_argument("--schema-prefix")
    args = p.parse_args(argv)
    configure_logging()
    settings = Settings.from_env(catalog=args.catalog, schema_prefix=args.schema_prefix)
    if args.local_dir is None and args.target == "local":
        p.error("--target local requires --local-dir")
    store = build_store(args, settings)
    run_ingest(store, settings, args.full_refresh, args.colcap_mode, args.offline_fixtures)
    return 0


if __name__ == "__main__":
    sys.exit(main())
