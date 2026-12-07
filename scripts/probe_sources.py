"""Probe the upstream data sources and report what is reachable.

Checks the verified endpoints: the TRM Socrata dataset and the two BanRep SDMX calls (daily TRM
and monthly COLCAP). Prints status, content type and the first 300 characters of each response,
and emits GitHub ``::notice`` annotations. There is no daily COLCAP API to probe: that series is
loaded from a manual export (see README).

Only the standard library plus (optionally) certifi is required. TLS verification is never
disabled.
"""

from __future__ import annotations

import ssl
import sys
import urllib.error
import urllib.request

try:
    import certifi

    CTX = ssl.create_default_context(cafile=certifi.where())
except ImportError:  # pragma: no cover
    CTX = ssl.create_default_context()

SDMX = "https://totoro.banrep.gov.co/sdmx/rest/data"
CHECKS = [
    (
        "TRM-socrata",
        "https://www.datos.gov.co/resource/32sa-8pi3.json?$limit=3&$order=vigenciadesde%20DESC",
        "application/json",
    ),
    ("TRM-sdmx", f"{SDMX}/BANREP.CIE,DF_TRM,1.0/all?startPeriod=2026-11-25", "text/csv"),
    ("COLCAP-monthly-sdmx", f"{SDMX}/BANREP.CIE,DF_COLCAP,1.0/all", "text/csv"),
]


def probe(label: str, url: str, accept: str) -> bool:
    req = urllib.request.Request(
        url, headers={"User-Agent": "trm-colcap-lakehouse-probe/0.1", "Accept": accept}
    )
    try:
        with urllib.request.urlopen(req, timeout=60, context=CTX) as resp:
            body = resp.read(4000).decode("utf-8", errors="replace")
            status, ctype = resp.status, resp.headers.get("Content-Type", "?")
    except urllib.error.HTTPError as exc:
        status, ctype, body = exc.code, exc.headers.get("Content-Type", "?"), ""
    except Exception as exc:  # noqa: BLE001
        print(f"[{label}] {url}\n  ERROR {type(exc).__name__}: {exc}")
        print(f"::notice title=probe::{label} ERROR {type(exc).__name__} {url}")
        return False
    snippet = " ".join(body[:300].split())
    print(f"[{label}] {url}\n  status={status} content-type={ctype}\n  first300={snippet}")
    print(f"::notice title=probe::{label} status={status} type={ctype} url={url}")
    return 200 <= status < 300


def main() -> int:
    results = [probe(*c) for c in CHECKS]
    return 0 if results[0] or results[1] else 1


if __name__ == "__main__":
    sys.exit(main())
