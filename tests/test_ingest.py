import json
from datetime import date

import pytest

from lakehouse import fixtures
from lakehouse.config import Settings
from lakehouse.ingest import read_state, run_ingest
from lakehouse.sources import trm as trm_src
from lakehouse.storage import LocalStore


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload


class FakeSession:
    def __init__(self, rows):
        self.rows, self.calls = rows, []

    def get(self, url, params, headers, timeout, verify):
        self.calls.append((params, headers))
        off, lim = params["$offset"], params["$limit"]
        return FakeResponse(self.rows[off : off + lim])


def test_trm_where_clause_uses_lookback():
    assert trm_src.build_where(None, 10) is None
    assert trm_src.build_where(date(2024, 1, 20), 10) == (
        "vigenciadesde > '2024-01-10T00:00:00.000'"
    )


def test_trm_paging_and_token():
    rows = fixtures.synthetic_trm(date(2024, 1, 1), date(2024, 3, 29))
    session = FakeSession(rows)
    got = trm_src.fetch_trm(None, app_token="tok", page_size=25, session=session)
    assert got == rows
    assert len(session.calls) == len(rows) // 25 + 1
    assert all(h == {"X-App-Token": "tok"} for _, h in session.calls)


def test_normalize_drops_rows_without_rate():
    assert trm_src.normalize_row({"valor": "", "vigenciadesde": "2024-01-01"}) is None
    out = trm_src.normalize_row({"valor": "4000", "vigenciadesde": "2024-01-01", "x": 1})
    assert out["vigenciahasta"] == "2024-01-01" and "x" not in out


def test_offline_fixtures_land_files_with_provenance(tmp_path):
    store = LocalStore(tmp_path)
    settings = Settings.from_env(catalog="", landing_root=str(tmp_path))
    counts = run_ingest(store, settings, offline_fixtures=True)
    assert counts["trm"] > 400 and counts["colcap"] > 400 and counts["colcap_monthly"] == 24
    files = list((tmp_path / "trm").glob("ingest_date=*/*.jsonl"))
    assert len(files) == 1
    first = json.loads(files[0].read_text().splitlines()[0])
    for key in ("_source", "_source_url", "_extracted_at_utc", "_license"):
        assert first[key]
    state = read_state(store, settings.watermark_key)
    assert state["trm"]["last_vigenciadesde"] and state["colcap"]["last_trade_date"]


def test_manual_colcap_files_processed_once(tmp_path):
    store = LocalStore(tmp_path)
    settings = Settings.from_env(catalog="", landing_root=str(tmp_path))
    recs = fixtures.synthetic_colcap(date(2024, 1, 2), date(2024, 1, 31))
    store.write_bytes("colcap/manual/export.csv", fixtures.colcap_csv_text(recs).encode("utf-8"))
    from datetime import datetime, timezone

    from lakehouse.ingest import ingest_colcap_manual

    state = {}
    now = datetime.now(timezone.utc)
    assert ingest_colcap_manual(store, settings, state, now) == len(recs)
    assert ingest_colcap_manual(store, settings, state, now) == 0
    assert state["colcap"]["last_trade_date"] == recs[-1][0].isoformat()


@pytest.mark.parametrize("bad", [b"Fecha;Valor\nxx;yy\n"])
def test_unparseable_manual_file_does_not_crash(tmp_path, bad):
    from datetime import datetime, timezone

    from lakehouse.ingest import ingest_colcap_manual

    store = LocalStore(tmp_path)
    settings = Settings.from_env(catalog="", landing_root=str(tmp_path))
    store.write_bytes("colcap/manual/bad.csv", bad)
    assert ingest_colcap_manual(store, settings, {}, datetime.now(timezone.utc)) == 0


def test_volume_store_uses_files_api():
    import io

    from lakehouse.storage import VolumeStore

    class Entry:
        def __init__(self, path, is_directory=False):
            self.path, self.is_directory = path, is_directory

    class FakeFiles:
        def __init__(self):
            self.blobs = {}

        def upload(self, path, contents, overwrite=None):
            self.blobs[path] = contents.read()

        def download(self, path):
            class R:
                contents = io.BytesIO(self.blobs[path])

            return R()

        def get_metadata(self, path):
            if path not in self.blobs:
                raise FileNotFoundError(path)

        def list_directory_contents(self, path):
            return [Entry(p) for p in self.blobs if p.startswith(path + "/")]

    class Client:
        files = FakeFiles()

    store = VolumeStore("/Volumes/workspace/trm_colcap_ops/landing", client=Client())
    store.write_bytes("colcap/manual/a.csv", b"x")
    assert store.exists("colcap/manual/a.csv") and not store.exists("nope")
    assert store.read_bytes("colcap/manual/a.csv") == b"x"
    assert store.list_files("colcap/manual") == ["colcap/manual/a.csv"]
