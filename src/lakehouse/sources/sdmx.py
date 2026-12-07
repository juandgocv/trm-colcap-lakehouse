"""Banco de la Republica SDMX REST client (verified endpoints).

* ``BANREP.CIE,DF_TRM,1.0``: daily TRM, one row per calendar day. Used as a fallback for the
  datos.gov.co dataset.
* ``BANREP.CIE,DF_COLCAP,1.0``: COLCAP, MONTHLY only. Used as an independent reference to
  reconcile month-end closes computed from the daily series.

The service only answers ``Accept: text/csv`` (other values return 406).
"""

from __future__ import annotations

import csv
import io
import logging
import time
from datetime import date, timedelta

import certifi
import requests

log = logging.getLogger(__name__)

BASE_URL = "https://totoro.banrep.gov.co/sdmx/rest/data"
TRM_FLOW = "BANREP.CIE,DF_TRM,1.0"
COLCAP_FLOW = "BANREP.CIE,DF_COLCAP,1.0"
TRM_SOURCE = "banrep.gov.co/sdmx/BANREP.CIE,DF_TRM,1.0"
COLCAP_MONTHLY_SOURCE = "banrep.gov.co/sdmx/BANREP.CIE,DF_COLCAP,1.0"


def flow_url(flow: str, start: date | None = None) -> str:
    url = f"{BASE_URL}/{flow}/all"
    return f"{url}?startPeriod={start.isoformat()}" if start else url


def fetch_csv(
    flow: str,
    start: date | None = None,
    session: requests.Session | None = None,
    retries: int = 3,
) -> tuple[str, str]:
    """Return ``(csv_text, url)``."""
    sess = session or requests.Session()
    url = flow_url(flow, start)
    for attempt in range(retries):
        try:
            resp = sess.get(url, headers={"Accept": "text/csv"}, timeout=90, verify=certifi.where())
            resp.raise_for_status()
            return resp.content.decode("utf-8-sig"), url
        except requests.RequestException as exc:
            if attempt == retries - 1:
                raise
            wait = 2**attempt
            log.warning("SDMX request failed (%s); retrying in %ss", exc, wait)
            time.sleep(wait)
    raise RuntimeError("unreachable")


def _rows(text: str) -> list[dict]:
    return list(csv.DictReader(io.StringIO(text)))


def parse_trm_csv(text: str) -> list[dict]:
    """Map SDMX daily rows to the landing schema of the datos.gov.co TRM source."""
    out = []
    for row in _rows(text):
        if row.get("CURRENCY") not in (None, "COP") or row.get("CURRENCY_DENOM") not in (
            None,
            "USD",
        ):
            continue
        if row.get("EXR_TYPE") not in (None, "NR00"):
            continue
        day, value = (row.get("TIME_PERIOD") or "")[:10], row.get("OBS_VALUE")
        if not day or not value:
            continue
        stamp = f"{day}T00:00:00.000"
        out.append(
            {
                "valor": value.strip(),
                "unidad": "COP",
                "vigenciadesde": stamp,
                "vigenciahasta": stamp,
            }
        )
    return out


def parse_colcap_monthly_csv(text: str) -> list[dict]:
    """Monthly index levels (``UNIT_MEASURE == IX``, ``FREQ == M``) as landing records."""
    out = []
    for row in _rows(text):
        if row.get("FREQ") not in (None, "M") or row.get("UNIT_MEASURE") not in (None, "IX"):
            continue
        period, value = (row.get("TIME_PERIOD") or "").strip(), row.get("OBS_VALUE")
        if not period or not value:
            continue
        out.append({"period": period[:7], "value": value.strip(), "unit_measure": "IX"})
    return out


def since_for(watermark: date | None, lookback_days: int) -> date | None:
    return None if watermark is None else watermark - timedelta(days=lookback_days)
