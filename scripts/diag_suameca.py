"""Diagnostic: fetch SUAMECA series 2500 with full TLS verification (certifi + issuer intermediate)."""
import json, re, ssl, urllib.request, certifi

H = "https://suameca.banrep.gov.co"
INTER = "http://cacerts.digicert.com/GeoTrustEVRSACAG2.crt"
der = urllib.request.urlopen(INTER, timeout=60).read()
ctx = ssl.create_default_context(cafile=certifi.where())
ctx.load_verify_locations(cadata=ssl.DER_cert_to_PEM_cert(der))
S = H + "/estadisticas-economicas-back/rest/estadisticaEconomicaRestService"
V = [("b1", S + "/consultaInformacionBasicaSerie?idSerie=2500")]
for td in (1, 2, 3):
    V.append((f"t{td}", S + f"/consultaInformacionSerieXTipoDato?idSerie=2500&tipoDato={td}&cantDatos=5"))
V.append(("f1", S + "/consultaInformacionSerieXTipoDatoXFechaDesde?idSerie=2500&tipoDato=1&cantDatos=5&frecuenciaDatos=D"))
for name, url in V:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "trm-colcap-lakehouse/0.1 (portfolio project)"})
        r = urllib.request.urlopen(req, timeout=120, context=ctx)
        body = r.read().decode("utf-8", "replace")
        print(f"::notice title={name}::x status={r.status} ct={r.headers.get('content-type')} size={len(body)} head={body[:700]!r}")
        d = json.loads(body)
        keys = list(d[0].keys()) if isinstance(d, list) and d and isinstance(d[0], dict) else (list(d.keys()) if isinstance(d, dict) else type(d).__name__)
        print(f"::notice title={name}keys::x {keys}")
        pairs = re.findall(r"\[\s*-?\d{11,13}\s*,\s*-?[\d.]+\s*\]", body)
        print(f"::notice title={name}pairs::x n={len(pairs)} first={pairs[:2]} last={pairs[-2:]}")
    except Exception as e:  # noqa: BLE001
        print(f"::notice title={name}::x ERROR {type(e).__name__} {e}")
