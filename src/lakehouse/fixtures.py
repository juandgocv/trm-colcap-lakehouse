"""Synthetic data generators. Everything produced here is FAKE and only used for tests,
offline development and the ``--offline-fixtures`` flag. It is not real market data."""

from __future__ import annotations

import math
import random
from datetime import date, timedelta

from lakehouse.calendar import business_days


def synthetic_trm(start: date, end: date, seed: int = 7) -> list[dict]:
    """TRM-like validity rows (strings, as Socrata returns them).

    Each row starts the day after a business day, so the row that follows a Friday starts on
    Saturday and runs through Monday, like real weekend rates.
    """
    rng = random.Random(seed)
    starts, level = [], 4000.0
    for bd in business_days(start, end):
        starts.append(bd + timedelta(days=1))
    rows = []
    for i, s in enumerate(starts):
        level *= math.exp(rng.gauss(0, 0.006))
        nxt = starts[i + 1] if i + 1 < len(starts) else s + timedelta(days=1)
        rows.append(
            {
                "valor": f"{level:.2f}",
                "unidad": "COP",
                "vigenciadesde": f"{s.isoformat()}T00:00:00.000",
                "vigenciahasta": f"{(nxt - timedelta(days=1)).isoformat()}T00:00:00.000",
            }
        )
    return rows


def synthetic_colcap(start: date, end: date, seed: int = 11) -> list[tuple[date, float]]:
    rng = random.Random(seed)
    level, out = 1400.0, []
    for d in business_days(start, end):
        level *= math.exp(rng.gauss(0.0002, 0.009))
        out.append((d, round(level, 2)))
    return out


def colcap_csv_text(records: list[tuple[date, float]], decimal_comma: bool = True) -> str:
    """CSV in the style of a Spanish-locale BanRep export (dd/mm/yyyy, semicolons)."""
    lines = ["Fecha;Valor"]
    for d, v in records:
        s = f"{v:.2f}"
        lines.append(f"{d.strftime('%d/%m/%Y')};{s.replace('.', ',') if decimal_comma else s}")
    return "\n".join(lines) + "\n"


def colcap_monthly_csv(daily: list[tuple[date, float]], noise: float = 0.0) -> str:
    """SDMX-style monthly CSV built from daily fixtures (month-end closes, synthetic)."""
    last: dict[str, float] = {}
    for d, v in daily:
        last[d.strftime("%Y-%m")] = v
    lines = ["DATAFLOW,FREQ,UNIT_MEASURE,TIME_PERIOD,OBS_VALUE"]
    for period, v in sorted(last.items()):
        lines.append(f"BANREP.CIE:DF_COLCAP(1.0),M,IX,{period},{v * (1 + noise):.2f}")
        lines.append(f"BANREP.CIE:DF_COLCAP(1.0),M,MPC,{period},0.5")
    return "\n".join(lines) + "\n"
