"""COLCAP ingestion from Banco de la Republica (SUAMECA series 2500).

Two modes:

* ``api``: calls ``COLCAP_API_URL``. The default URL is a best guess and is UNVERIFIED: the
  SUAMECA programmatic endpoint is not publicly documented and the host has had TLS chain
  problems. Override it once a working URL is confirmed (run ``scripts/probe_sources.py``).
* ``file``: parses the manual Excel/CSV export that BanRep offers on the series page, dropped
  into ``landing/colcap/manual/``. This path always works.

Parsers return ``(trade_date, value)`` tuples with real Python types; the caller serialises
them to ISO strings for the landing zone.
"""

from __future__ import annotations

import csv
import io
import logging
import os
import re
from datetime import date, datetime, timedelta, timezone

import certifi
import requests

log = logging.getLogger(__name__)

SERIES_ID = 2500
# UNVERIFIED best-guess URL template. Placeholders: {series_id}, {start}, {end} (ISO dates).
DEFAULT_API_URL = (
    "https://suameca.banrep.gov.co/estadisticas-economicas/rest/consultaDatosService/"
    "consultaMercadoSerie?idSerie={series_id}&fechaInicio={start}&fechaFin={end}"
)

SPANISH_MONTHS = {
    "ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6,
    "jul": 7, "ago": 8, "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dic": 12,
}  # fmt: skip

DATE_HEADERS = ("fecha", "date", "periodo")
VALUE_HEADERS = ("valor", "colcap", "indice", "value", "cierre")


class ColcapParseError(ValueError):
    pass


# ---- scalar parsers ------------------------------------------------------------------------
def parse_number(raw) -> float:
    """Parse numbers written with decimal comma or point, with optional thousands separators."""
    if isinstance(raw, (int, float)):
        return float(raw)
    s = str(raw).strip().replace(" ", "").replace(" ", "")
    if not s:
        raise ColcapParseError("empty number")
    if "," in s and "." in s:
        # the right-most separator is the decimal one
        if s.rfind(",") > s.rfind("."):
            s = s.replace(".", "").replace(",", ".")
        else:
            s = s.replace(",", "")
    elif "," in s:
        s = s.replace(",", ".") if s.count(",") == 1 else s.replace(",", "")
    elif s.count(".") > 1:
        s = s.replace(".", "")
    elif "." in s and re.fullmatch(r"\d{1,3}\.\d{3}", s):
        s = s.replace(".", "")  # "1.500" in a Spanish export is one thousand five hundred
    try:
        return float(s)
    except ValueError as exc:
        raise ColcapParseError(f"bad number {raw!r}") from exc


def parse_date(raw) -> date:
    """Parse ISO, dd/mm/yyyy, dd-mm-yyyy, '5 ene 2024', epoch milliseconds and datetimes."""
    if isinstance(raw, datetime):
        return raw.date()
    if isinstance(raw, date):
        return raw
    if isinstance(raw, (int, float)) and raw > 10**10:
        return datetime.fromtimestamp(raw / 1000, tz=timezone.utc).date()
    s = str(raw).strip()
    if re.fullmatch(r"\d{10,13}", s):
        return parse_date(int(s))
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", s)
    if m:
        return date(int(m[1]), int(m[2]), int(m[3]))
    m = re.match(r"^(\d{1,2})[/\-.](\d{1,2})[/\-.](\d{4})", s)
    if m:
        return date(int(m[3]), int(m[2]), int(m[1]))  # Spanish convention: day first
    m = re.match(r"^(\d{1,2})\s*(?:de\s+)?([A-Za-z]{3,5})\.?\s*(?:de\s+)?(\d{4})$", s)
    if m:
        key = m[2].lower()
        key = key if key in SPANISH_MONTHS else key[:3]
        if key in SPANISH_MONTHS:
            return date(int(m[3]), SPANISH_MONTHS[key], int(m[1]))
    raise ColcapParseError(f"bad date {raw!r}")


# ---- API mode ------------------------------------------------------------------------------
def parse_api_payload(payload) -> list[tuple[date, float]]:
    """Accept ``[[date, value], ...]``, ``[{fecha, valor}, ...]`` or an object wrapping either."""
    if isinstance(payload, dict):
        for key in ("data", "datos", "results", "items", "series", "values"):
            if key in payload:
                return parse_api_payload(payload[key])
        raise ColcapParseError(f"unrecognised payload keys: {sorted(payload)[:5]}")
    if not isinstance(payload, list):
        raise ColcapParseError("payload is neither list nor object")
    out: dict[date, float] = {}
    for item in payload:
        if isinstance(item, (list, tuple)) and len(item) >= 2:
            raw_d, raw_v = item[0], item[1]
        elif isinstance(item, dict):
            lowered = {str(k).lower(): v for k, v in item.items()}
            raw_d = next((lowered[k] for k in DATE_HEADERS if k in lowered), None)
            raw_v = next((lowered[k] for k in VALUE_HEADERS if k in lowered), None)
        else:
            continue
        if raw_d is None or raw_v in (None, ""):
            continue
        try:
            out[parse_date(raw_d)] = parse_number(raw_v)
        except ColcapParseError as exc:
            log.warning("COLCAP api: skipping record %r (%s)", item, exc)
    return sorted(out.items())


def fetch_colcap_api(
    since: date | None,
    until: date | None = None,
    url_template: str | None = None,
    session: requests.Session | None = None,
) -> list[tuple[date, float]]:
    template = url_template or os.environ.get("COLCAP_API_URL") or DEFAULT_API_URL
    start = (since or date(2008, 1, 15)).isoformat()
    end = (until or date.today()).isoformat()
    url = template.format(series_id=SERIES_ID, start=start, end=end)
    sess = session or requests.Session()
    resp = sess.get(url, timeout=60, verify=certifi.where(), headers={"Accept": "application/json"})
    resp.raise_for_status()
    if "json" not in resp.headers.get("Content-Type", "").lower():
        raise ColcapParseError(f"expected JSON from {url}, got {resp.headers.get('Content-Type')}")
    return parse_api_payload(resp.json())


def api_window_start(watermark: date | None, lookback_days: int) -> date | None:
    return None if watermark is None else watermark - timedelta(days=lookback_days)


# ---- file mode -----------------------------------------------------------------------------
def _find_columns(header: list) -> tuple[int, int]:
    low = [str(h).strip().lower() if h is not None else "" for h in header]
    d = next((i for i, h in enumerate(low) if h in DATE_HEADERS), None)
    v = next((i for i, h in enumerate(low) if h in VALUE_HEADERS), None)
    if d is None or v is None:
        raise ColcapParseError(f"could not find date/value columns in header {header!r}")
    return d, v


def _rows_to_records(rows: list[list]) -> list[tuple[date, float]]:
    header_idx = None
    for i, row in enumerate(rows[:20]):  # BanRep exports may carry a title block above the header
        try:
            _find_columns(row)
            header_idx = i
            break
        except ColcapParseError:
            continue
    if header_idx is None:
        raise ColcapParseError("no header row with Fecha/Valor columns found")
    d_i, v_i = _find_columns(rows[header_idx])
    out: dict[date, float] = {}
    for row in rows[header_idx + 1 :]:
        if len(row) <= max(d_i, v_i) or row[d_i] in (None, "") or row[v_i] in (None, ""):
            continue
        try:
            out[parse_date(row[d_i])] = parse_number(row[v_i])
        except ColcapParseError as exc:
            log.warning("COLCAP file: skipping row %r (%s)", row, exc)
    return sorted(out.items())


def parse_csv_bytes(data: bytes) -> list[tuple[date, float]]:
    text = None
    for enc in ("utf-8-sig", "latin-1"):
        try:
            text = data.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    sample = text[:2048]
    delimiter = ";" if sample.count(";") >= sample.count(",") and ";" in sample else ","
    if "\t" in sample and sample.count("\t") > sample.count(delimiter):
        delimiter = "\t"
    rows = list(csv.reader(io.StringIO(text), delimiter=delimiter))
    return _rows_to_records(rows)


def parse_xlsx_bytes(data: bytes) -> list[tuple[date, float]]:
    from openpyxl import load_workbook

    wb = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    rows = [list(r) for r in wb.worksheets[0].iter_rows(values_only=True)]
    return _rows_to_records(rows)


def parse_manual_file(name: str, data: bytes) -> list[tuple[date, float]]:
    lower = name.lower()
    if lower.endswith((".xlsx", ".xlsm")):
        return parse_xlsx_bytes(data)
    if lower.endswith((".csv", ".txt")):
        return parse_csv_bytes(data)
    raise ColcapParseError(f"unsupported manual file type: {name} (use .csv or .xlsx)")
