import io
from datetime import date

import pytest
from openpyxl import Workbook

from lakehouse import fixtures
from lakehouse.sources import colcap as c


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("1.523,45", 1523.45),
        ("1523,45", 1523.45),
        ("1,523.45", 1523.45),
        ("1523.45", 1523.45),
        ("1.523", 1523.0),
        (1523.45, 1523.45),
        (" 1 523,4 ", 1523.4),
    ],
)
def test_parse_number(raw, expected):
    assert c.parse_number(raw) == pytest.approx(expected)


def test_parse_number_rejects_garbage():
    with pytest.raises(c.ColcapParseError):
        c.parse_number("n/a")


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("02/01/2024", date(2024, 1, 2)),
        ("2024-01-02T00:00:00.000", date(2024, 1, 2)),
        ("5 ene 2024", date(2024, 1, 5)),
        ("15 de sept de 2023", date(2023, 9, 15)),
        (1704153600000, date(2024, 1, 2)),
    ],
)
def test_parse_date(raw, expected):
    assert c.parse_date(raw) == expected


def test_day_first_not_month_first():
    assert c.parse_date("03/04/2024") == date(2024, 4, 3)


def test_csv_semicolon_decimal_comma_roundtrip():
    recs = [(date(2024, 1, 2), 1500.25), (date(2024, 1, 3), 1512.8)]
    text = fixtures.colcap_csv_text(recs, decimal_comma=True)
    assert c.parse_csv_bytes(text.encode("utf-8")) == recs


def test_csv_with_title_block_and_latin1():
    text = 'Indice COLCAP\nFuente: BanRep\nFecha,COLCAP\n02/01/2024,"1.500,5"\n'
    out = c.parse_csv_bytes(text.encode("latin-1"))
    assert out == [(date(2024, 1, 2), 1500.5)]


def test_xlsx_native_types():
    wb = Workbook()
    ws = wb.active
    ws.append(["Fecha", "Valor"])
    ws.append(["02/01/2024", "1.500,5"])
    ws.append([date(2024, 1, 3), 1512.8])
    buf = io.BytesIO()
    wb.save(buf)
    out = c.parse_manual_file("export.xlsx", buf.getvalue())
    assert out == [(date(2024, 1, 2), 1500.5), (date(2024, 1, 3), 1512.8)]


def test_missing_columns_raise():
    with pytest.raises(c.ColcapParseError):
        c.parse_csv_bytes(b"a,b\n1,2\n")


def test_unsupported_extension():
    with pytest.raises(c.ColcapParseError):
        c.parse_manual_file("x.pdf", b"")


def test_api_payload_list_of_pairs_and_objects():
    pairs = c.parse_api_payload([["2024-01-02", 1500.5], ["2024-01-03", "1512,8"], ["bad", 1]])
    assert pairs == [(date(2024, 1, 2), 1500.5), (date(2024, 1, 3), 1512.8)]
    objs = c.parse_api_payload({"data": [{"fecha": "02/01/2024", "valor": "1.500,5"}]})
    assert objs == [(date(2024, 1, 2), 1500.5)]


def test_api_payload_unknown_shape():
    with pytest.raises(c.ColcapParseError):
        c.parse_api_payload({"foo": 1})
