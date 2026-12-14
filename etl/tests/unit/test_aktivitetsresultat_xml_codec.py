# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Round-trip tests for the unpacked-XML archive codec.

The archive must hold exactly what the FHIR worker's lossless parse produces:
decoding the stored rows has to give dataclasses equal to a fresh parse, with
the same Python types (``""`` vs ``None``, ``int``, tz-aware vs naive datetimes).

Every XML literal in the test suite and the SFI fixture files is used as a case,
plus synthetic edge cases. Each case is checked against the worker itself
(``_parse_xml_lossless_for_rows``) and pushed through a fake table that applies
the DDL's column types, so a layout or size drift between codec and DDL fails
here rather than on the server.
"""

from __future__ import annotations

import ast
import re
from dataclasses import fields
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from DSA.FHIR.utils.ifdb.aktivitetsresultat_identifiers import _build_aktivitets_id
from DSA.FHIR.utils.ifdb.xml_parsing_workers import _parse_xml_lossless_for_rows
from DSI.oracle.ifdb_xml import aktivitetsresultat_codec as codec
from DSI.oracle.ifdb_xml.aktivitetsresultat_parser import parse_aktivitetsresultat_xml

pytestmark = pytest.mark.unit

_ETL = Path(__file__).resolve().parents[2]
_DDL_DIR = _ETL / "infrastructure" / "ddl" / "sources" / "ifdb"
_ROOT = "Afdelingsydelsesresultat"


# ---------------------------------------------------------------------------
# Corpus
# ---------------------------------------------------------------------------


def _test_suite_xml_literals() -> list[tuple[str, str]]:
    """Every string literal in etl/tests that looks like (a piece of) IFDB XML.

    Fragments without the root element are also wrapped in it, because many
    tests build their documents from such fragments.
    """
    cases: list[tuple[str, str]] = []
    for path in sorted((_ETL / "tests").rglob("*.py")):
        if path.name == Path(__file__).name:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
                continue
            text = node.value
            label = f"{path.stem}:{node.lineno}"
            if _ROOT in text:
                cases.append((label, text))
            elif re.search(r"<(Element|Klynge|Repetition|Kontekst)\b", text):
                cases.append((f"{label}:fragment", text))
                cases.append((f"{label}:wrapped", f"<{_ROOT}>{text}</{_ROOT}>"))
    for path in sorted((_ETL / "tests" / "fixtures").rglob("*.xml")):
        cases.append((path.name, path.read_text(encoding="utf-8")))
    return cases


def _kontekst(tag: str, tidspunkt: str, tidsstempel: str = "1700000000123") -> str:
    return (
        f"<{tag}><bruger> u </bruger><PersId>P1</PersId><Rolle>Læge</Rolle>"
        f"<AdministrativEnhed>Afd. Ø</AdministrativEnhed>"
        f"<AdministrativEnhedId>123</AdministrativEnhedId>"
        f"<Tidspunkt>{tidspunkt}</Tidspunkt><Tidsstempel>{tidsstempel}</Tidsstempel>"
        f"<Status>Endelig</Status></{tag}>"
    )


_LONG = "x" * 9000 + "æøå"
_SYNTHETIC: list[tuple[str, Any]] = [
    ("none", None),
    ("empty", ""),
    ("whitespace_only", "   \n\t "),
    ("malformed", "<Afdelingsydelsesresultat><Element>"),
    ("trailing_garbage", f"<{_ROOT}><Element><Navn>A</Navn></Element></{_ROOT}>\x00junk"),
    ("tom_no_elements", f"<{_ROOT}><Overskrift>Kun overskrift</Overskrift></{_ROOT}>"),
    (
        "personale_rolle",
        f"<{_ROOT}><Element><Navn>PersonaleRolle</Navn><Vaerdi>Sygeplejerske</Vaerdi></Element>"
        f"<Element><Navn>Personale</Navn><Vaerdi>Hansen</Vaerdi><PersId>9</PersId></Element>"
        f"</{_ROOT}>",
    ),
    (
        "selektion_nested_repetition",
        f"<{_ROOT}><Klynge type='sekvens'><Navn>Ydre</Navn><Ledetekst>L1</Ledetekst>"
        f"<Repetition><Klynge type='selektion'><Navn>Valg</Navn>"
        f"<ValgLedetekst> Valgt </ValgLedetekst><Selektion><Element type='kode'>"
        f"<Navn>Kode</Navn><Vaerdi>DX</Vaerdi><Kode>DJ06</Kode></Element></Selektion>"
        f"</Klynge><Repetition><Element><Navn>Inderst</Navn><Vaerdi>1</Vaerdi></Element>"
        f"</Repetition></Repetition></Klynge><Sekvens><Element><Navn>Løs</Navn></Element>"
        f"</Sekvens></{_ROOT}>",
    ),
    (
        "kontekst_tz_aware_and_naive_microseconds",
        f"<{_ROOT}><Kontekst>"
        + _kontekst("Oprettet", "2024-03-01T10:15:30.123456+02:00")
        + _kontekst("Aendret", "2024-03-01T10:15:30.000001")
        + _kontekst("Besluttet", "2024-03-01T08:15:30Z", "-5")
        + f"</Kontekst><Element><Navn>A</Navn><Vaerdi>1</Vaerdi></Element></{_ROOT}>",
    ),
    (
        "kontekst_unparseable_values_keep_defaults",
        f"<{_ROOT}><Kontekst>"
        + _kontekst("Oprettet", "ikke en dato", "ikke et tal")
        + f"</Kontekst><Element><Navn>A</Navn></Element></{_ROOT}>",
    ),
    (
        "empty_and_whitespace_values",
        f"<{_ROOT}><Element><Navn>Tom</Navn><Vaerdi></Vaerdi></Element>"
        f"<Element><Navn>Blank</Navn><Vaerdi>  </Vaerdi><Kode> </Kode></Element>"
        f"<Element><Navn>CRLF</Navn><Vaerdi>a&#13;\nb</Vaerdi></Element></{_ROOT}>",
    ),
    (
        "unicode_and_supplementary",
        f"<{_ROOT}><Overskrift>Ærø 😀</Overskrift><Element><Navn>Ångst</Navn>"
        f"<Vaerdi>𝔘𝔫𝔦 – “quoted” ✓</Vaerdi></Element></{_ROOT}>",
    ),
    (
        "very_long_values",
        f"<{_ROOT}><Ledetekst>{_LONG}</Ledetekst><Element><Navn>Lang</Navn>"
        f"<Vaerdi>{_LONG}</Vaerdi><Ledetekst>{_LONG}</Ledetekst></Element></{_ROOT}>",
    ),
    (
        "deep_klynge_hierarchy",
        f"<{_ROOT}>"
        + "<Klynge type='sekvens'><Navn>K</Navn>" * 40
        + "<Element><Navn>Dyb</Navn><Vaerdi>v</Vaerdi></Element>"
        + "</Klynge>" * 40
        + f"</{_ROOT}>",
    ),
]

_CORPUS = _test_suite_xml_literals() + _SYNTHETIC
# The parent PK is NVARCHAR(50) NOT NULL; a non-numeric id gives aktivitets_id 0.
_OBJEKT_IDS = ("1234567", "not-a-number")


def test_corpus_collects_the_suite_fixtures():
    """Guard the guard: an empty corpus would let every round-trip pass vacuously."""
    suite = _test_suite_xml_literals()
    assert len(suite) > 60
    assert any(label.endswith(".xml") for label, _ in suite)


# ---------------------------------------------------------------------------
# Fake table: applies the DDL's types the way the server and driver would
# ---------------------------------------------------------------------------


def _ddl_columns(table: str) -> dict[str, tuple[str, int | None, bool]]:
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


_HEADER_DDL = _ddl_columns("ifdb_aktivitetsresultat_xml")
_ELEMENT_DDL = _ddl_columns("ifdb_aktivitetsresultat_xml_element")
_WRITER_COLUMNS = {
    "SRC_DW_TIMESTAMP_UPDATE",
    "dw_timestamp_insert",
    "dw_timestamp_update",
    "dw_is_deleted",
}
_RANGES = {"INT": (-(2**31), 2**31 - 1), "BIGINT": (-(2**63), 2**63 - 1)}


def _store(ddl: dict[str, tuple[str, int | None, bool]], row: dict[str, Any]) -> dict[str, Any]:
    """Insert + select one row: type/size/NULL checks, then fresh value objects back."""
    stored: dict[str, Any] = {}
    for col, value in row.items():
        base, max_len, nullable = ddl[col]
        if value is None:
            assert nullable, f"{col} is NOT NULL"
            stored[col] = None
        elif base == "BIT":
            assert type(value) is int and value in (0, 1), f"{col}: {value!r} into BIT"
            stored[col] = bool(value)  # the driver reads BIT back as bool
        elif base in _RANGES:
            assert type(value) is int, f"{col}: {type(value).__name__} into {base}"
            lo, hi = _RANGES[base]
            assert lo <= value <= hi, f"{col}: {value} out of {base} range"
            stored[col] = int(str(value))
        else:
            assert isinstance(value, str), f"{col}: {type(value).__name__} into {base}"
            if max_len is not None:
                assert codec.utf16_len(value) <= max_len, f"{col}: would be truncated"
            if base == "VARCHAR":
                assert value.isascii(), f"{col}: non-ASCII into VARCHAR"
            stored[col] = "".join(list(value))
    return stored


def _db_round_trip(result: codec.UnpackResult):
    header, elements = codec.encode(result)
    stored_header = _store(_HEADER_DDL, header)
    stored_elements = [_store(_ELEMENT_DDL, e) for e in elements]
    return codec.decode(stored_header, list(reversed(stored_elements)))


# ---------------------------------------------------------------------------
# Strict comparison: == plus exact types and tzinfo
# ---------------------------------------------------------------------------


def _assert_identical(actual: Any, expected: Any, where: str = "") -> None:
    assert type(actual) is type(expected), f"{where}: {type(actual)} != {type(expected)}"
    if isinstance(expected, list):
        assert len(actual) == len(expected), where
        for i, (a, e) in enumerate(zip(actual, expected, strict=True)):
            _assert_identical(a, e, f"{where}[{i}]")
    elif hasattr(expected, "__dataclass_fields__"):
        assert actual == expected, where
        for f in fields(expected):
            _assert_identical(
                getattr(actual, f.name), getattr(expected, f.name), f"{where}.{f.name}"
            )
    elif isinstance(expected, datetime):
        assert actual == expected and actual.tzinfo == expected.tzinfo, where
        assert actual.utcoffset() == expected.utcoffset(), where
    else:
        assert actual == expected, where


def _worker_output(objekt_id: Any, xml: Any):
    """What the FHIR worker produces for one parent row today."""
    parsed, kontekst, _errors = _parse_xml_lossless_for_rows(
        [{"OBJEKT_ID": objekt_id, "XML": xml}],
        SimpleNamespace(warning=lambda *a, **k: None, info=lambda *a, **k: None),
    )
    return parsed[0], kontekst[0]


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("objekt_id", _OBJEKT_IDS)
@pytest.mark.parametrize(("label", "xml"), _CORPUS, ids=[label for label, _ in _CORPUS])
def test_archive_round_trip_equals_the_worker_parse(label, xml, objekt_id):
    expected_rows, expected_kontekst = _worker_output(objekt_id, xml)
    result = codec.unpack_xml(objekt_id, xml)

    _assert_identical(result.rows, expected_rows, f"{label} unpack rows")
    _assert_identical(result.kontekst, expected_kontekst, f"{label} unpack kontekst")

    rows, kontekst = _db_round_trip(result)
    _assert_identical(rows, expected_rows, f"{label} rows")
    _assert_identical(kontekst, expected_kontekst, f"{label} kontekst")


@pytest.mark.parametrize("xml", [None, ""])
def test_missing_xml_stores_no_rows_and_decodes_to_none(xml):
    result = codec.unpack_xml("42", xml)
    header, elements = codec.encode(result)
    assert (result.outcome, header["ROW_COUNT"], elements) == (codec.OUTCOME_NO_XML, 0, [])
    assert codec.decode(header, elements) == (None, None)


def test_whitespace_only_xml_is_parsed_into_the_error_sentinel_row():
    """``not xml`` is False for whitespace, so the parser's XML Fejl row is stored."""
    result = codec.unpack_xml("42", "  ")
    assert result.outcome == codec.OUTCOME_PARSED
    assert [(r.xml_status, r.xml_status_text) for r in result.rows] == [(-1, "XML Fejl")]


def test_parser_exception_matches_the_worker_message_and_shape(monkeypatch):
    def _boom(**_kwargs):
        raise RecursionError("too deep")

    from DSA.FHIR.utils.ifdb import xml_parsing_workers

    monkeypatch.setattr(codec, "parse_aktivitetsresultat_xml", _boom)
    monkeypatch.setattr(xml_parsing_workers, "parse_aktivitetsresultat_xml", _boom)
    _idx, w_rows, w_kontekst, w_errors, w_message = xml_parsing_workers._parse_xml_lossless_worker(
        (0, _build_aktivitets_id("77"), "<x/>", None)
    )

    result = codec.unpack_xml("77", "<x/>")
    assert (result.outcome, result.rows, result.kontekst) == (
        codec.OUTCOME_ERROR,
        w_rows,
        w_kontekst,
    )
    assert result.parse_error == w_message
    assert w_errors == 1
    assert _db_round_trip(result) == ([], None)


def test_decode_stamps_the_parents_timestamp_like_the_parser():
    """``OPDATERET_TID`` is a column of the parent, so it is passed in, not stored."""
    label, xml = _test_suite_xml_literals()[0]
    stamp = datetime(2026, 8, 11, 4, 58, tzinfo=UTC)
    header, elements = codec.encode(codec.unpack_xml(1499, xml, None))

    decoded = codec.decode(header, elements, stamp)

    assert decoded == parse_aktivitetsresultat_xml(
        xml, _build_aktivitets_id(1499), opdateret_tid=stamp
    ), label
    assert decoded[1] is not None and decoded[1].opdateret_tid == stamp


def test_decode_sorts_elements_by_row_seq():
    xml = (
        f"<{_ROOT}>"
        + "".join(f"<Element><Navn>N{i}</Navn></Element>" for i in range(5))
        + f"</{_ROOT}>"
    )
    header, elements = codec.encode(codec.unpack_xml("1", xml))
    shuffled = [elements[i] for i in (3, 0, 4, 1, 2)]
    rows, _ = codec.decode(header, shuffled)
    assert [r.element_navn for r in rows] == [f"N{i}" for i in range(5)]


@pytest.mark.parametrize("drop", [0, -1])
def test_decode_refuses_a_partial_element_set(drop):
    xml = f"<{_ROOT}><Element><Navn>A</Navn></Element><Element><Navn>B</Navn></Element></{_ROOT}>"
    header, elements = codec.encode(codec.unpack_xml("1", xml))
    del elements[drop]
    with pytest.raises(ValueError, match="ROW_SEQ"):
        codec.decode(header, elements)


def test_encode_refuses_a_value_that_would_be_truncated():
    xml = f"<{_ROOT}><Element><Navn>{'n' * 4001}</Navn></Element></{_ROOT}>"
    with pytest.raises(ValueError, match="ELEMENT_NAVN"):
        codec.encode(codec.unpack_xml("1", xml))


def test_encode_counts_supplementary_characters_as_two_nvarchar_units():
    xml = f"<{_ROOT}><Element><Navn>{'😀' * 2001}</Navn></Element></{_ROOT}>"
    with pytest.raises(ValueError, match="UTF-16"):
        codec.encode(codec.unpack_xml("1", xml))


def test_encoded_columns_match_the_ddl():
    """A column only in the codec fails the INSERT; one only in the DDL is never written."""
    header, elements = codec.encode(codec.unpack_xml("1", f"<{_ROOT}><Element/></{_ROOT}>"))
    assert set(header) | _WRITER_COLUMNS == set(_HEADER_DDL)
    assert set(elements[0]) | {"dw_timestamp_insert", "dw_timestamp_update"} == set(_ELEMENT_DDL)
    assert set(codec.HEADER_COLUMNS) == set(header)
    assert set(codec.ELEMENT_COLUMNS) == set(elements[0])


class _RecordingCursor:
    def __init__(self, tables: dict[str, list[dict[str, Any]]]) -> None:
        self._tables = tables
        self._result: list[tuple] = []
        self.description: list[tuple] = []
        self.params: list[tuple] = []

    def execute(self, sql: str, params: tuple) -> None:
        self.params.append(params)
        table = "element" if "_element]" in sql else "header"
        cols = re.findall(r"\[(\w+)\]", sql.split(" FROM ", 1)[0])
        rows = [r for r in self._tables[table] if r["OBJEKT_ID"] in params]
        self.description = [(c,) for c in cols]
        self._result = [tuple(r.get(c) for c in cols) for r in rows]

    def fetchall(self) -> list[tuple]:
        return self._result

    def close(self) -> None:
        pass


def test_load_unpacked_groups_rows_per_parent_in_param_limited_chunks():
    tables: dict[str, list[dict[str, Any]]] = {"header": [], "element": []}
    xml = f"<{_ROOT}><Element><Navn>A</Navn></Element><Element><Navn>B</Navn></Element></{_ROOT}>"
    ids = [str(i) for i in range(1500)]
    for objekt_id in ids:
        header, elements = codec.encode(codec.unpack_xml(objekt_id, xml))
        tables["header"].append({**header, "SRC_DW_TIMESTAMP_UPDATE": None, "dw_is_deleted": False})
        tables["element"].extend(elements)
    cursor = _RecordingCursor(tables)

    loaded = codec.load_unpacked(SimpleNamespace(cursor=lambda: cursor), [*ids, "missing"])

    assert set(loaded) == set(ids)
    assert max(len(p) for p in cursor.params) <= 1000
    header, elements = loaded["1499"]
    assert codec.decode(header, elements) == parse_aktivitetsresultat_xml(xml, 1499)


# ---------------------------------------------------------------------------
# Derived values: stored == what the builders compute from the parsed rows
# ---------------------------------------------------------------------------

_MODEL_NAMES = ("Blodtryk V1.2", None)


def _stored_rows_and_derivations(objekt_id: Any, xml: Any, model_name: str | None):
    """Unpack, push through the DDL-typed fake table, read back rows + derivations."""
    header, elements = codec.encode(codec.unpack_xml(objekt_id, xml, model_name))
    stored_header = _store(_HEADER_DDL, header)
    stored_elements = list(reversed([_store(_ELEMENT_DDL, e) for e in elements]))
    rows, _kontekst = codec.decode(stored_header, stored_elements)
    return rows, codec.decode_derivations(stored_header, stored_elements)


def _expected_element(row, model_name: str | None) -> dict[str, Any]:
    """The per-row values, recomputed with the builders' functions one by one."""
    from DSA.FHIR.Observation.observation_sfi_builder import _is_numeric_sfi_row
    from DSA.FHIR.Questionnaire.Questionnaire_IFDB import _is_value_carrying_row
    from DSA.FHIR.utils.code_normalization import extract_xml_clinical_diagnosis_code
    from DSA.FHIR.utils.ifdb.sfi_contract import generate_sfi_code, infer_sfi_datatype
    from DSA.FHIR.utils.ifdb.sks_vaerdi_tillaegskoder import convert_value_tillaegskode

    code: tuple[str | None, str | None] = (None, None)
    if row.raekke_type == "Element":
        code = generate_sfi_code(row.element_element_id, row.element_navn, model_name)
    elif row.raekke_type == "Selektion":
        code = generate_sfi_code(None, row.klynge_navn, model_name)
    return {
        "sfi_code": code[0],
        "sfi_status": code[1],
        "sfi_datatype": infer_sfi_datatype(row.element_type, row.element_vaerdi),
        "is_value_carrying": _is_value_carrying_row(row),
        "is_numeric_sfi": _is_numeric_sfi_row(row),
        "xml_diagnosis_code": extract_xml_clinical_diagnosis_code(
            element_navn=row.element_navn,
            element_kode=row.element_kode,
            element_vaerdi=row.element_vaerdi,
            element_original_kode=row.element_original_kode,
        ),
        "value_tillaegskode": convert_value_tillaegskode(row.element_navn, row.element_vaerdi),
    }


@pytest.mark.parametrize("model_name", _MODEL_NAMES)
@pytest.mark.parametrize(("label", "xml"), _CORPUS, ids=[label for label, _ in _CORPUS])
def test_stored_derivations_equal_the_builders_recomputation(label, xml, model_name):
    from DSA.FHIR.Aktivitetsresultat.routing_glue import _has_value_bearing_xml_rows
    from DSA.FHIR.Observation.observation_sfi_builder import (
        _would_emit_numeric_sfi_observation,
    )
    from DSA.FHIR.Procedure.procedure_aktivitetsresultat_builder import (
        _extract_xml_procedure_payload,
    )
    from DSA.FHIR.Questionnaire.Questionnaire_IFDB import build_questionnaire_items_dict
    from DSA.FHIR.QuestionnaireResponse.QuestionnaireResponse_IFDB import (
        build_questionnaire_response_items_dict,
    )
    from DSA.FHIR.utils.ifdb.sfi_extraction import extract_sfi_datapoints

    rows, document = _stored_rows_and_derivations("1234567", xml, model_name)

    assert document is not None, label
    assert document.model_name == model_name
    assert document.has_value_bearing_rows == _has_value_bearing_xml_rows(rows)
    assert len(document.elements) == len(rows or ())
    if not rows:
        return
    derived = codec.RowDerivations(rows, document)
    for seq, row in enumerate(rows):
        stored = derived[row]
        expected = _expected_element(row, model_name)
        actual = {field: getattr(stored, field) for field in expected}
        assert actual == expected, f"{label} ROW_SEQ={seq}"

    # Where the builders consume the values, the stored ones give the same output.
    mn = str(model_name) if model_name else None
    assert extract_sfi_datapoints(rows, mn, "3", derived=derived) == extract_sfi_datapoints(
        rows, mn, "3"
    )
    assert build_questionnaire_items_dict(
        rows, model_name, derived
    ) == build_questionnaire_items_dict(rows, model_name)
    assert build_questionnaire_response_items_dict(
        rows, model_name, derived
    ) == build_questionnaire_response_items_dict(rows, model_name)
    assert _extract_xml_procedure_payload(rows, derived) == _extract_xml_procedure_payload(rows)
    assert [_would_emit_numeric_sfi_observation(r, derived) for r in rows] == [
        _would_emit_numeric_sfi_observation(r) for r in rows
    ]


def test_derivation_corpus_reaches_every_derived_value():
    """Guard the guard: the corpus must exercise each derived value with a non-trivial result."""
    seen: dict[str, set[Any]] = {}
    for _label, xml in _CORPUS:
        _rows, document = _stored_rows_and_derivations("1", xml, "M")
        for element in document.elements:
            for field in fields(element):
                seen.setdefault(field.name, set()).add(getattr(element, field.name))
        seen.setdefault("has_value_bearing_rows", set()).add(document.has_value_bearing_rows)
    for flag in (
        "is_sfi_datapoint",
        "is_value_carrying",
        "is_numeric_sfi",
        "has_value_bearing_rows",
    ):
        assert seen[flag] == {True, False}, flag
    for value in ("sfi_unit", "xml_diagnosis_code", "value_tillaegskode"):
        assert seen[value] - {None, ""}, value
    assert {"integer", "decimal", "string", "coding"} <= seen["sfi_datatype"]
    assert {"active", "review"} <= seen["sfi_status"]


def test_a_derivation_error_stores_no_values_and_keeps_the_parse(monkeypatch):
    from DSI.oracle.ifdb_xml import aktivitetsresultat_derivations

    def _boom(_rows, _model_name):
        raise ValueError("Exceeds the limit (4300 digits)")

    monkeypatch.setattr(aktivitetsresultat_derivations, "derive_document", _boom)
    xml = f"<{_ROOT}><Element><Navn>A</Navn><Vaerdi>1</Vaerdi></Element></{_ROOT}>"
    result = codec.unpack_xml("7", xml, "M")

    assert result.derived is None
    assert "4300 digits" in result.derivation_error
    header, elements = codec.encode(result)
    assert header["HAS_VALUE_BEARING_ROWS"] is None
    assert all(e[c] is None for e in elements for c in ("SFI_CODE", "SFI_DATATYPE"))
    assert codec.decode_derivations(header, elements) is None
    assert codec.decode(header, elements) == parse_aktivitetsresultat_xml(xml, 7)


def test_decode_derivations_refuses_a_missing_required_value():
    xml = f"<{_ROOT}><Element><Navn>A</Navn></Element></{_ROOT}>"
    header, elements = codec.encode(codec.unpack_xml("1", xml, "M"))
    elements[0]["SFI_DATATYPE"] = None
    with pytest.raises(ValueError, match="sfi_datatype"):
        codec.decode_derivations(header, elements)


def test_row_derivations_refuse_a_row_that_is_not_the_parents():
    xml = f"<{_ROOT}><Element><Navn>A</Navn></Element></{_ROOT}>"
    rows, document = _stored_rows_and_derivations("1", xml, "M")
    derived = codec.RowDerivations(rows, document)
    other_rows, _ = parse_aktivitetsresultat_xml(xml, 1)

    assert other_rows[0] == rows[0]
    with pytest.raises(KeyError):
        derived[other_rows[0]]
    with pytest.raises(ValueError, match="stored derivations"):
        codec.RowDerivations(rows + other_rows, document)
