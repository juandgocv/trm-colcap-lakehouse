"""TRM client (datos.gov.co, Socrata dataset 32sa-8pi3).

Rows are one per validity range, not one per day: a rate published for a Saturday can be valid
through Monday. All JSON values are strings; they are kept as strings in the landing zone and
cast in silver.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import date, timedelta

import certifi
import requests

from lakehouse.config import TRM_URL

log = logging.getLogger(__name__)

FIELDS = ("valor", "unidad", "vigenciadesde", "vigenciahasta")


def build_where(since: date | None, lookback_days: int) -> str | None:
    """SoQL ``$where`` clause for the incremental window, or ``None`` for a full load."""
    if since is None:
        return None
    start = since - timedelta(days=lookback_days)
    return f"vigenciadesde > '{start.isoformat()}T00:00:00.000'"


def normalize_row(row: dict) -> dict | None:
    """Keep the four business fields; drop rows without a rate or a start date."""
    if not row.get("valor") or not row.get("vigenciadesde"):
        return None
    out = {k: (str(row[k]) if row.get(k) is not None else None) for k in FIELDS}
    if out["vigenciahasta"] is None:
        out["vigenciahasta"] = out["vigenciadesde"]
    return out


def fetch_trm(
    since: date | None = None,
    lookback_days: int = 10,
    app_token: str | None = None,
    page_size: int = 5000,
    session: requests.Session | None = None,
    retries: int = 4,
) -> list[dict]:
    """Download TRM rows, paging with ``$limit``/``$offset`` ordered by ``vigenciadesde``."""
    sess = session or requests.Session()
    token = app_token if app_token is not None else os.environ.get("SOCRATA_APP_TOKEN")
    headers = {"X-App-Token": token} if token else {}
    where = build_where(since, lookback_days)
    rows: list[dict] = []
    offset = 0
    while True:
        params = {"$order": "vigenciadesde", "$limit": page_size, "$offset": offset}
        if where:
            params["$where"] = where
        for attempt in range(retries):
            try:
                resp = sess.get(
                    TRM_URL, params=params, headers=headers, timeout=60, verify=certifi.where()
                )
                resp.raise_for_status()
                page = resp.json()
                break
            except (requests.RequestException, ValueError) as exc:
                if attempt == retries - 1:
                    raise
                wait = 2**attempt
                log.warning("TRM request failed (%s); retrying in %ss", exc, wait)
                time.sleep(wait)
        rows.extend(page)
        if len(page) < page_size:
            break
        offset += page_size
    clean = [r for r in (normalize_row(x) for x in rows) if r]
    log.info("TRM: fetched %d rows (%d usable)", len(rows), len(clean))
    return clean
