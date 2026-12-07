"""Daily COLCAP ingestion from a manual export of Banco de la Republica (SUAMECA series 2500).

There is no documented free API for the daily series. The SUAMECA site backend is undocumented
and returned empty data in probes, so there is intentionally NO api mode. The user exports the
series from the SUAMECA page as Excel or CSV and drops the file into ``landing/colcap/manual/``
(or runs ``python -m lakehouse.ingest colcap-file <path>``). The parsers handle Spanish locale
dates (dd/mm/yyyy, "5 ene 2024") and decimal commas.

The suameca.banrep.gov.co host serves an incomplete TLS certificate chain. Verification is never
disabled; download the export in a browser instead.

Parsers return ``(trade_date, value)`` tuples with real Python types; the caller serialises
them to ISO strings for the landing zone.
"""

from __future__ import annotations

import csv
import io
import logging
import re
from datetime import date, datetime, timezone

log = logging.getLogger(__name__)

SERIES_ID = 2500
EXPORT_PAGE = (
    "https://suameca.banrep.gov.co/estadisticas-economicas/informacionSerie/2500/"
    "indice_mercado_accionario_colcap"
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
    m = re.match(r"^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})", s)  # ISO and BanRep yyyy/mm/dd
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


# ---- file mode -----------------------------------------------------------------------------
def _find_columns(header: list) -> tuple[int, int]:
    low = [str(h).strip().lower() if h is not None else "" for h in header]
    d = next((i for i, h in enumerate(low) if h in DATE_HEADERS), None)
    v = next((i for i, h in enumerate(low) if h in VALUE_HEADERS), None)
    if v is None:  # BanRep SUAMECA exports label the value column "Índice COLCAP"
        v = next((i for i, h in enumerate(low) if i != d and "colcap" in h), None)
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
