# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Round-trip tests for the unpacked RIS_YDELSE XML codec.

The archive must answer the three parser calls the FHIR builders make
(``extract_ris_services_from_xml``, ``extract_ris_row_fields``,
``ris_xml_is_malformed``) exactly as the parser does: same return value with the
same key order and types, same logged warning, same strict-mode error, for any
``objekt_id`` and ``context`` a caller passes.

Every RIS-looking XML literal in the test suite is a case, plus synthetic edge
cases. Each case is pushed through a fake table that applies the DDL's column
types, with rows read back in shuffled order.
"""

from __future__ import annotations

import ast
import json
import random
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from DSI.oracle.ifdb_xml import ris_ydelse_codec as codec
from DSI.oracle.ifdb_xml.ris_ydelse_parser import (
    extract_ris_row_fields,
    extract_ris_services_from_xml,
    ris_xml_is_malformed,
)

pytestmark = pytest.mark.unit

_ETL = Path(__file__).resolve().parents[2]
_DDL_DIR = _ETL / "infrastructure" / "ddl" / "sources" / "ifdb"
_RIS_TAG = re.compile(r"<(\w+:)?(service|rekvisition|diagnose|kontakt|tillaegskode)\b", re.I)


# ---------------------------------------------------------------------------
# Corpus
# ---------------------------------------------------------------------------


def test_suite_ris_xml_literals() -> list[tuple[str, str]]:
    """Every string literal in etl/tests that looks like (a piece of) RIS XML.

    A fragment is also wrapped in ``<rekvisition>``, since tests build their
    documents from such pieces.
    """
    cases: list[tuple[str, str]] = []
    for path in sorted((_ETL / "tests").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
                continue
            text = node.value
            if not _RIS_TAG.search(text):
                continue
            label = f"{path.stem}:{node.lineno}"
            cases.append((label, text))
            if not text.lstrip().startswith("<"):
                continue
            cases.append((f"{label}:wrapped", f"<rekvisition>{text}</rekvisition>"))
    return cases


test_suite_ris_xml_literals.__test__ = False  # a corpus builder, not a test

_NS = 'xmlns="http://systematic.dk/epj/PFPAS/xml/RISYdelse/Ydelse" xmlns:p="urn:p"'
_LONG = "x" * 9000 + "æøå😀"

SYNTHETIC: list[tuple[str, Any]] = [
    ("none", None),
    ("empty", ""),
    ("whitespace_only", "  \n\t "),
    ("malformed_unclosed", "<rekvisition><service><kode>A</kode>"),
    ("malformed_garbage", "not xml at all"),
    ("malformed_trailing", "<rekvisition/>junk"),
    ("root_only", "<rekvisition/>"),
    (
        "default_and_prefixed_namespaces",
        f"<p:local {_NS}><rekvisition><p:service><kode>UXA1</kode>"
        f"<p:tillaegskode>ZZ1</p:tillaegskode></p:service></rekvisition></p:local>",
    ),
    (
        "mixed_case_tags",
        "<Rekvisition><SERVICE><Kode>UXB2</Kode><TillaegsKode>ZZ2</TillaegsKode></SERVICE>"
        "<Prioritet>akut</Prioritet></Rekvisition>",
    ),
    (
        "space_sentinel_everywhere",
        "<r><kontakt><type>SPACE</type><psykiatrisk>space</psykiatrisk></kontakt>"
        "<diagnose><kode>SPACE</kode><type> Space </type></diagnose>"
        "<rekvisition><prioritet>SPACE</prioritet><start>SPACE</start>"
        "<rekvirent><institution>SPACE</institution></rekvirent>"
        "<service><kode>SPACE</kode><kode>UXC3</kode><tillaegskode>SPACE</tillaegskode>"
        "<tillaegskode>ZZ3</tillaegskode></service></rekvisition></r>",
    ),
    (
        "code_less_services_keep_absolute_positions",
        "<rekvisition><service><tillaegskode>ZZ0</tillaegskode></service>"
        "<service><kode>UXD1</kode></service><service/><service><kode> UXD4 </kode>"
        "<tillaegskode>ZZ4a</tillaegskode><tillaegskode>ZZ4b</tillaegskode>"
        "<tillaegskode>ZZ4a</tillaegskode></service></rekvisition>",
    ),
    (
        "first_kode_wins_and_nested_service",
        "<rekvisition><service><kode>UXE1</kode><kode>UXE2</kode>"
        "<service><kode>UXE3</kode></service></service></rekvisition>",
    ),
    (
        "top_level_kode_fallback_with_tillaeg",
        "<rekvisition><kode>UXF1</kode><tillaegskode>ZZF</tillaegskode>"
        "<x><kode>UXF2</kode></x></rekvisition>",
    ),
    (
        "fallback_skips_diagnose_kode",
        "<r><diagnose><kode>DZ016</kode><tillaegskode>DD1</tillaegskode></diagnose>"
        "<rekvisition><other><kode>UXG1</kode></other></rekvisition></r>",
    ),
    ("only_diagnose_kode", "<r><diagnose><kode>DZ016</kode><type>A</type></diagnose></r>"),
    (
        "multiple_diagnose_blocks_warn",
        "<r><diagnose><kode>DA1</kode></diagnose><diagnose><kode>DA2</kode></diagnose>"
        "<rekvisition><service><kode>UXH1</kode></service></rekvisition></r>",
    ),
    (
        "multiple_kode_in_one_diagnose_warn",
        "<r><diagnose><kode>DB1</kode><kode>DB2</kode><type>B</type></diagnose></r>",
    ),
    (
        "org_blocks_partial_and_kontakt_partial",
        "<r><kontakt><starttidspunkt>202601010800</starttidspunkt>"
        "<behandlingsansvarlig><afdeling>04.1</afdeling></behandlingsansvarlig></kontakt>"
        "<rekvisition><rekvirent><type>AFDELING</type></rekvirent>"
        "<producent><institution>6008</institution><afdeling></afdeling></producent>"
        "<service><kode>UXI1</kode></service></rekvisition></r>",
    ),
    (
        "empty_blocks_leave_keys_out",
        "<r><kontakt><type/></kontakt><diagnose/><rekvisition><rekvirent/>"
        "<producent><institution>  </institution></producent></rekvisition></r>",
    ),
    (
        "full_clinical_shape",
        f"<p:local {_NS}><kontakt><starttidspunkt>202605111423</starttidspunkt><type>A</type>"
        "<henvisningsmaade>A</henvisningsmaade><afslutningsmaade>X</afslutningsmaade>"
        "<psykiatrisk>N</psykiatrisk><behandlingsansvarlig><institution>4202</institution>"
        "<afdeling>04.1</afdeling><type>AFDELING</type></behandlingsansvarlig></kontakt>"
        "<diagnose><type>A</type><kode>DZ016</kode></diagnose><rekvisition>"
        "<start>202605111423</start><prioritet>P3</prioritet><rekvirent>"
        "<institution>4202</institution><afdeling>04.1</afdeling><type>AFDELING</type>"
        "</rekvirent><producent><institution>6008</institution><afdeling>05.3</afdeling>"
        "</producent><service><kode>SKS.a.proUXRC00</kode><tillaegskode>ZZ1234</tillaegskode>"
        "</service></rekvisition></p:local>",
    ),
    (
        "unicode_cdata_entities_and_long_values",
        f"<r><kontakt><type><![CDATA[Æ & Ø]]></type></kontakt><rekvisition>"
        f"<prioritet>{_LONG}</prioritet><service><kode>U&amp;X😀</kode>"
        f"<tillaegskode>{_LONG}</tillaegskode></service></rekvisition></r>",
    ),
]

SYN = dict(SYNTHETIC)
CORPUS = test_suite_ris_xml_literals() + SYNTHETIC
# OBJEKT_ID as stored (NVARCHAR) and as the Procedure builder normalizes it.
OBJEKT_IDS = ("RIS-001", "123")


def test_corpus_collects_the_suite_fixtures():
    """Guard the guard: an empty corpus would let every round-trip pass vacuously."""
    suite = test_suite_ris_xml_literals()
    assert len(suite) > 30
    labels = {label.split(":")[0] for label, _ in suite}
    assert {"test_ris_ydelse_lossless", "test_servicerequest_transforms"} <= labels


# ---------------------------------------------------------------------------
# Fake table: applies the DDL's types the way the server and driver would
# ---------------------------------------------------------------------------


def ddl_columns(table: str) -> dict[str, tuple[str, int | None, bool]]:
    """{column: (base type, max length or None, nullable)} from the CREATE TABLE."""
    text = (_DDL_DIR / f"{table}.sql").read_text(encoding="utf-8")
    block = text.split(f"CREATE TABLE [arc].[{table}] (", 1)[1].split("CONSTRAINT [PK_", 1)[0]
    columns: dict[str, tuple[str, int | None, bool]] = {}
    for match in re.finditer(
        r"^\s*\[(\w+)\]\s+(\w+)(?:\((\w+)(?:,\s*\d+)?\))?\s+(NOT NULL|NULL)", block, re.M
    ):
        name, base, size, nullability = match.groups()
        max_len = int(size) if size and size.isdigit() and base.upper().endswith("CHAR") else None
        columns[name] = (base.upper(), max_len, nullability == "NULL")
    return columns


HEADER_DDL = ddl_columns("ifdb_ris_ydelse_xml")
SERVICE_DDL = ddl_columns("ifdb_ris_ydelse_xml_service")
TILLAEG_DDL = ddl_columns("ifdb_ris_ydelse_xml_service_tillaegskode")
_WRITER_COLUMNS = {
    "SRC_DW_TIMESTAMP_UPDATE",
    "dw_timestamp_insert",
    "dw_timestamp_update",
    "dw_is_deleted",
}
_INT_RANGE = (-(2**31), 2**31 - 1)


def store(ddl: dict[str, tuple[str, int | None, bool]], row: dict[str, Any]) -> dict[str, Any]:
    """Insert + select one row: type/size/NULL checks, then fresh value objects back."""
    stored: dict[str, Any] = {}
    for col, value in row.items():
        base, max_len, nullable = ddl[col]
        if value is None:
            assert nullable, f"{col} is NOT NULL"
            stored[col] = None
        elif base == "INT":
            assert type(value) is int, f"{col}: {type(value).__name__} into INT"
            assert _INT_RANGE[0] <= value <= _INT_RANGE[1], f"{col}: out of INT range"
            stored[col] = int(str(value))
        elif base == "BIT":
            assert value in (0, 1), f"{col}: {value!r} into BIT"
            stored[col] = bool(value)  # the driver returns BIT as bool
        else:
            assert isinstance(value, str), f"{col}: {type(value).__name__} into {base}"
            if max_len is not None:
                utf16_len = len(value) + sum(1 for ch in value if ord(ch) > 0xFFFF)
                assert utf16_len <= max_len, f"{col}: would be truncated"
            if base == "VARCHAR":
                assert value.isascii(), f"{col}: non-ASCII into VARCHAR"
            stored[col] = "".join(list(value))
    return stored


def db_round_trip(objekt_id: Any, xml: Any, seed: int = 0) -> codec.RisYdelseXml:
    """unpack → encode → typed store → shuffled read-back → decode."""
    header, services, koder = codec.encode(codec.unpack_ris_xml(objekt_id, xml))
    rng = random.Random(seed)
    stored_services = [store(SERVICE_DDL, s) for s in services]
    stored_koder = [store(TILLAEG_DDL, k) for k in koder]
    rng.shuffle(stored_services)
    rng.shuffle(stored_koder)
    return codec.decode(store(HEADER_DDL, header), stored_services, stored_koder)


# ---------------------------------------------------------------------------
# Comparison: value, types and key order
# ---------------------------------------------------------------------------


def ordered(value: Any) -> str:
    """Canonical text that keeps key order and distinguishes types (1 vs "1", "" vs None)."""
    return json.dumps(value, ensure_ascii=False, sort_keys=False)


class RecordingContext:
    def __init__(self) -> None:
        self.messages: list[str] = []
        self.log = SimpleNamespace(warning=self.messages.append)


def call(fn: Any, **kwargs: Any) -> tuple[str, Any, list[str]]:
    """('ok', ordered result, warnings) or ('raise', (type, message), warnings)."""
    ctx = RecordingContext()
    try:
        result = fn(context=ctx, **kwargs)
    except Exception as exc:  # noqa: BLE001 - the exception itself is compared
        return "raise", (type(exc).__name__, str(exc)), ctx.messages
    return "ok", ordered(result), ctx.messages


def assert_same_answers(record: Any, objekt_id: Any, xml: Any) -> None:
    for strict in (False, True):
        expected = call(
            lambda **kw: extract_ris_services_from_xml(xml, **kw),
            objekt_id=objekt_id,
            strict_source_validation=strict,
        )
        actual = call(record.services, objekt_id=objekt_id, strict_source_validation=strict)
        assert actual == expected, f"services(strict={strict})"
    expected_fields = call(lambda **kw: extract_ris_row_fields(xml, **kw), objekt_id=objekt_id)
    assert call(record.row_fields, objekt_id=objekt_id) == expected_fields, "row_fields"
    # Without a context nothing is logged and the result is the same.
    assert ordered(record.services(objekt_id=objekt_id)) == ordered(
        extract_ris_services_from_xml(xml, objekt_id=objekt_id)
    )
    assert ordered(record.row_fields(objekt_id=objekt_id)) == ordered(
        extract_ris_row_fields(xml, objekt_id=objekt_id)
    )
    assert record.is_malformed is ris_xml_is_malformed(xml)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("objekt_id", OBJEKT_IDS)
@pytest.mark.parametrize(("label", "xml"), CORPUS, ids=[label for label, _ in CORPUS])
def test_archive_answers_every_parser_call_like_the_parser(label, xml, objekt_id):
    assert_same_answers(db_round_trip(objekt_id, xml), objekt_id, xml)
    assert_same_answers(codec.InlineRisYdelseXml(xml), objekt_id, xml)


def test_answers_are_fresh_copies():
    """A caller mutating a returned list or dict must not change the next answer."""
    record = db_round_trip("1", SYN["unicode_cdata_entities_and_long_values"])
    first = record.services(objekt_id="1")
    first[0]["tillaegskoder"].append("X")
    record.row_fields(objekt_id="1")["kontakt"]["type"] = "changed"
    assert record.services(objekt_id="1") != first
    assert record.row_fields(objekt_id="1")["kontakt"]["type"] == "Æ & Ø"


@pytest.mark.parametrize(
    ("xml", "outcome"),
    [
        (None, codec.OUTCOME_NO_XML),
        ("", codec.OUTCOME_NO_XML),
        ("   ", codec.OUTCOME_NO_XML),
        ("<a>", codec.OUTCOME_MALFORMED),
        ("<a/>", codec.OUTCOME_PARSED),
    ],
)
def test_outcome_and_malformed_flag(xml, outcome):
    result = codec.unpack_ris_xml("1", xml)
    header, _, _ = codec.encode(result)
    assert (header["PARSE_OUTCOME"], header["IS_MALFORMED"]) == (
        outcome,
        int(outcome == codec.OUTCOME_MALFORMED),
    )
    assert (header["PARSE_ERROR"] is not None) is (outcome == codec.OUTCOME_MALFORMED)


def test_messages_carry_the_callers_objekt_id_not_the_placeholder():
    record = db_round_trip("RIS-9", "<rekvisition>")
    ctx = RecordingContext()
    record.services(objekt_id="ANDET-ID", context=ctx)
    assert ctx.messages == ["Skipping RIS row ANDET-ID: XML parse error in RIS_YDELSE.XML"]
    with pytest.raises(ValueError, match=r"^RIS_YDELSE row 7 has invalid XML: "):
        record.services(objekt_id=7, strict_source_validation=True)
    assert codec.OBJEKT_ID_PLACEHOLDER not in str(record)
    assert "RIS-9" not in str(record)


def test_encoded_columns_match_the_ddl():
    """A column only in the codec fails the INSERT; one only in the DDL is never written."""
    header, services, koder = codec.encode(codec.unpack_ris_xml("1", SYN["full_clinical_shape"]))
    assert set(header) | _WRITER_COLUMNS == set(HEADER_DDL)
    assert set(services[0]) | {"dw_timestamp_insert", "dw_timestamp_update"} == set(SERVICE_DDL)
    assert set(koder[0]) | {"dw_timestamp_insert", "dw_timestamp_update"} == set(TILLAEG_DDL)
    assert tuple(header) == codec.HEADER_COLUMNS
    assert tuple(services[0]) == codec.SERVICE_COLUMNS
    assert tuple(koder[0]) == codec.TILLAEGSKODE_COLUMNS


def test_encode_refuses_a_shape_it_cannot_store():
    result = codec.unpack_ris_xml("1", SYN["full_clinical_shape"])
    extra_key = {**result.services[0], "new": 1}
    with pytest.raises(ValueError, match="unexpected shape"):
        codec.encode(_replace(result, services=[extra_key]))
    with pytest.raises(ValueError, match="does not store"):
        codec.encode(_replace(result, row_fields={**result.row_fields, "new": "x"}))
    with pytest.raises(ValueError, match="None values"):
        codec.encode(_replace(result, row_fields={"diagnose_kode": None}))
    with pytest.raises(TypeError, match="element_nummer"):
        codec.encode(_replace(result, services=[{**result.services[0], "element_nummer": "1"}]))


def _replace(result: codec.RisUnpackResult, **changes: Any) -> codec.RisUnpackResult:
    from dataclasses import replace

    return replace(result, **changes)


def _stored(xml: str):
    header, services, koder = codec.encode(codec.unpack_ris_xml("1", xml))
    return (
        store(HEADER_DDL, header),
        [store(SERVICE_DDL, s) for s in services],
        [store(TILLAEG_DDL, k) for k in koder],
    )


def test_decode_refuses_missing_or_orphan_rows():
    xml = SYN["code_less_services_keep_absolute_positions"]
    header, services, koder = _stored(xml)
    with pytest.raises(ValueError, match="SERVICE_SEQ"):
        codec.decode(header, services[:-1], koder)
    with pytest.raises(ValueError, match="SEQ"):
        codec.decode(header, services, koder[:-1])
    orphan = {**koder[0], "SERVICE_SEQ": 99}
    with pytest.raises(ValueError, match="not stored"):
        codec.decode(header, services, [*koder, orphan])


def test_decode_refuses_an_inconsistent_header():
    header, services, koder = _stored("<a>")
    with pytest.raises(ValueError, match="IS_MALFORMED"):
        codec.decode({**header, "IS_MALFORMED": False}, services, koder)
    header, services, koder = _stored("<a/>")
    with pytest.raises(ValueError, match="STRICT_ERROR"):
        codec.decode({**header, "STRICT_ERROR": "x"}, services, koder)


class _RecordingCursor:
    def __init__(self, tables: dict[str, list[dict[str, Any]]]) -> None:
        self._tables = tables
        self._result: list[tuple] = []
        self.description: list[tuple] = []
        self.params: list[tuple] = []

    def execute(self, sql: str, params: tuple) -> None:
        self.params.append(params)
        table = re.search(r"FROM \[arc\]\.\[(\w+)\]", sql).group(1)
        cols = re.findall(r"\[(\w+)\]", sql.split(" FROM ", 1)[0])
        rows = [r for r in self._tables[table] if r["OBJEKT_ID"] in params]
        self.description = [(c,) for c in cols]
        self._result = [tuple(r.get(c) for c in cols) for r in rows]

    def fetchall(self) -> list[tuple]:
        return self._result

    def close(self) -> None:
        pass


def test_load_unpacked_groups_rows_per_parent_in_param_limited_chunks():
    xml = SYN["code_less_services_keep_absolute_positions"]
    tables: dict[str, list[dict[str, Any]]] = {
        "ifdb_ris_ydelse_xml": [],
        "ifdb_ris_ydelse_xml_service": [],
        "ifdb_ris_ydelse_xml_service_tillaegskode": [],
    }
    ids = [str(i) for i in range(1500)]
    for objekt_id in ids:
        header, services, koder = codec.encode(codec.unpack_ris_xml(objekt_id, xml))
        tables["ifdb_ris_ydelse_xml"].append(
            {**header, "SRC_DW_TIMESTAMP_UPDATE": None, "dw_is_deleted": False}
        )
        tables["ifdb_ris_ydelse_xml_service"].extend(services)
        tables["ifdb_ris_ydelse_xml_service_tillaegskode"].extend(koder)
    cursor = _RecordingCursor(tables)

    loaded = codec.load_unpacked(SimpleNamespace(cursor=lambda: cursor), [*ids, "missing"])

    assert set(loaded) == set(ids)
    assert max(len(p) for p in cursor.params) <= 1000
    record = codec.decode(*loaded["1499"])
    assert_same_answers(record, "1499", xml)
