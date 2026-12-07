"""Probe the upstream data sources and report what is reachable.

Tries the TRM Socrata endpoint and several candidate COLCAP (BanRep SUAMECA) URLs, prints
status, content type and the first 300 characters of each response, and emits GitHub
``::notice`` annotations so the result is visible in the Actions run summary.

Only the standard library plus (optionally) certifi is required.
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

TRM_URL = "https://www.datos.gov.co/resource/32sa-8pi3.json?$limit=3&$order=vigenciadesde%20DESC"

# UNVERIFIED candidates: the SUAMECA programmatic endpoint is not publicly documented.
COLCAP_CANDIDATES = [
    "https://suameca.banrep.gov.co/estadisticas-economicas/informacionSerie/2500/indice_mercado_accionario_colcap",
    "https://suameca.banrep.gov.co/estadisticas-economicas/rest/consultaDatosService/consultaMercadoSerie?idSerie=2500",
    "https://suameca.banrep.gov.co/estadisticas-economicas/rest/consultaDatosService/consultaMercadoSerie?idSerie=2500&fechaInicio=2024-01-01&fechaFin=2024-01-31",
    "https://totoro.banrep.gov.co/estadisticas-economicas/rest/consultaDatosService/consultaMercadoSerie?idSerie=2500",
]


def probe(label: str, url: str) -> bool:
    req = urllib.request.Request(url, headers={"User-Agent": "trm-colcap-lakehouse-probe/0.1"})
    try:
        with urllib.request.urlopen(req, timeout=30, context=CTX) as resp:
            body = resp.read(2000).decode("utf-8", errors="replace")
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
    ok_trm = probe("TRM", TRM_URL)
    for i, url in enumerate(COLCAP_CANDIDATES, 1):
        probe(f"COLCAP-{i}", url)
    return 0 if ok_trm else 1


if __name__ == "__main__":
    sys.exit(main())
