# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The SFI path reads unpacked XML from the archive instead of parsing it inline.

The archive holds exactly what the lossless parser produced, so swapping the
source must leave everything downstream untouched: the loader returns the same
``(parsed_by_index, kontekst_by_index, xml_errors)`` as the inline parse, and
the orchestrator builds identical FHIR dicts from it. A missing or stale
unpack fails the run instead of being parsed inline.

The codec is replaced by a fake whose ``decode`` runs the real parser on the
row's XML — the codec's own encode/decode round trip is tested on its own. Its
``decode_derivations`` returns what the real unpack stores for the row, so the
builders run on stored derived values (SFI code, datatype, flags, …) on the
archive path and compute them on the inline path; a perturbed stored value
must show up in the output.
"""

from __future__ import annotations

import dataclasses
import itertools
import uuid
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from DSA.FHIR.Aktivitetsresultat import orchestrator as akt_orchestrator
from DSA.FHIR.Aktivitetsresultat.references import ResolvedRefLookup
from DSA.FHIR.Aktivitetsresultat.routing_glue import _get_routing_resolver
from DSA.FHIR.utils.ifdb import xml_parsing_workers as akt_xml
from DSA.FHIR.utils.ifdb.aktivitetsresultat_identifiers import _build_aktivitets_id
from DSA.FHIR.utils.ifdb.xml_archive_guard import XmlArchiveNotReadyError
from DSI.oracle.ifdb_xml import aktivitetsresultat_codec as real_codec
from tests.unit.test_aktivitetsresultat_dict_parity import FULL_XML
from utils.fhir import resource_ids

pytestmark = pytest.mark.unit

_XML_FIXTURES = sorted(
    (Path(__file__).parents[1] / "fixtures" / "ifdb_sfi" / "xml").glob("case_*.xml")
)
_TS = datetime(2026, 8, 11, 5, 0, 0)
_RAISES_FOR_OBJEKT_ID = 9104


def _row(objekt_id: int, xml: str | None, kode: str = "A01") -> dict[str, Any]:
    return {
        "OBJEKT_ID": str(objekt_id),
        "PATIENT_ID": objekt_id + 100_000,
        "ENCOUNTER_ID": objekt_id + 200_000,
        "EPISODE_OF_CARE_ID": objekt_id + 300_000,
        "UDFOERELSE_ID": None,
        "AKTIVITETTYPE_KODE": kode,
        "AKTIVITETTYPE_KODETEKST": "Aktivitet",
        "RESULTATTYPE_KODE": "R01",
        "RESULTATTYPE_KODETEKST": "Resultat",
        "MODELLERINGSNAVN": "Model",
        "MODELLERINGSVERSION": "1",
        "OVERSKRIFT": f"Overskrift {objekt_id}",
        "XML": xml,
        "KLADDE": 0,
        "PERIOD_START": "2026-08-10T10:30:00",
        "OPDATERET_TID": "11AUG2026:04:58:00",
        "SLETTET": 0,
        "dw_timestamp_update": _TS,
    }


# Routes from the routing seed, so the fixtures reach Observation, Procedure and QR.
_KODE_BY_FIXTURE = {
    "case_01_procedure_blodtryk.xml": "SKS.a.proZZ3160",
    "case_02_observation_saturation.xml": (
        "KPYdelser.Afdelingsydelser.Afdelingsydelser.Maalinger.Saturation"
    ),
}


def _fixture_rows() -> list[dict[str, Any]]:
    """Representative rows: every SFI fixture, a full XML, no XML, malformed, parser crash."""
    rows = [
        _row(
            9000 + idx,
            path.read_text(encoding="utf-8"),
            _KODE_BY_FIXTURE.get(path.name, "A01"),
        )
        for idx, path in enumerate(_XML_FIXTURES, start=1)
    ]
    rows.append(_row(9100, FULL_XML, "SKS.a.proZZ3140"))
    rows.append(_row(9101, None))
    rows.append(_row(9102, ""))
    rows.append(_row(9103, "<Afdelingsydelsesresultat><Klynge>"))
    rows.append(_row(_RAISES_FOR_OBJEKT_ID, FULL_XML))
    return rows


@pytest.fixture
def parser_crashes_for_one_row(monkeypatch):
    """Make the real parser raise for one row, so both paths see an exception."""
    real_parse = akt_xml.parse_aktivitetsresultat_xml

    def _parse(*, xml_string, aktivitets_id, opdateret_tid=None):
        if aktivitets_id == _RAISES_FOR_OBJEKT_ID:
            raise ValueError("synthetic parser failure")
        return real_parse(
            xml_string=xml_string, aktivitets_id=aktivitets_id, opdateret_tid=opdateret_tid
        )

    monkeypatch.setattr(akt_xml, "parse_aktivitetsresultat_xml", _parse)


class _FakeCodec:
    """Stands in for the codec: headers per parent, ``decode`` runs the real parser."""

    OUTCOME_NO_XML = "NO_XML"
    OUTCOME_ERROR = "ERROR"
    OUTCOME_PARSED = "PARSED"
    OUTCOME_NOT_STORED = real_codec.OUTCOME_NOT_STORED
    HEADER_TABLE = "arc.ifdb_aktivitetsresultat_xml"
    ELEMENT_TABLE = "arc.ifdb_aktivitetsresultat_xml_element"
    RowDerivations = real_codec.RowDerivations

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.unpacked: dict[Any, tuple[dict[str, Any], list[dict[str, Any]]]] = {}
        self.load_calls: list[tuple[Any, list[Any]]] = []
        # Applied to each stored DocumentDerivation before it is returned.
        self.perturb: Callable[[Any, Any], Any] = lambda _objekt_id, document: document
        for row in rows:
            self.unpacked[row["OBJEKT_ID"]] = (self._header(row), [])

    def _header(self, row: dict[str, Any]) -> dict[str, Any]:
        header = {
            "OBJEKT_ID": row["OBJEKT_ID"],
            "PARSE_OUTCOME": self.OUTCOME_PARSED,
            "PARSE_ERROR": None,
            "SRC_DW_TIMESTAMP_UPDATE": row["dw_timestamp_update"],
            "_XML": row["XML"],
            "_MODELLERINGSNAVN": row["MODELLERINGSNAVN"],
        }
        if not row["XML"]:
            header["PARSE_OUTCOME"] = self.OUTCOME_NO_XML
            return header
        try:
            akt_xml.parse_aktivitetsresultat_xml(
                xml_string=str(row["XML"]),
                aktivitets_id=_build_aktivitets_id(row["OBJEKT_ID"]),
            )
        except Exception as exc:
            header["PARSE_OUTCOME"] = self.OUTCOME_ERROR
            aktivitets_id = _build_aktivitets_id(row["OBJEKT_ID"])
            header["PARSE_ERROR"] = f"XML parse error for aktivitets_id={aktivitets_id}: {exc}"
        return header

    def load_unpacked(self, conn: Any, objekt_ids: list[Any]):
        self.load_calls.append((conn, list(objekt_ids)))
        return {oid: self.unpacked[oid] for oid in objekt_ids if oid in self.unpacked}

    def decode(
        self,
        header: dict[str, Any],
        _elements: list[dict[str, Any]],
        opdateret_tid: datetime | None = None,
    ):
        if header["PARSE_OUTCOME"] == self.OUTCOME_NO_XML:
            return None, None
        if header["PARSE_OUTCOME"] == self.OUTCOME_ERROR:
            return [], None
        return akt_xml.parse_aktivitetsresultat_xml(
            xml_string=str(header["_XML"]),
            aktivitets_id=_build_aktivitets_id(header["OBJEKT_ID"]),
            opdateret_tid=opdateret_tid,
        )

    def decode_derivations(self, header: dict[str, Any], _elements: list[dict[str, Any]]):
        """What the real unpack stores for the row, read back through the real codec."""
        result = real_codec.unpack_xml(
            header["OBJEKT_ID"], header["_XML"], header["_MODELLERINGSNAVN"]
        )
        stored_header, stored_elements = real_codec.encode(result)
        document = real_codec.decode_derivations(stored_header, stored_elements)
        return self.perturb(header["OBJEKT_ID"], document)


class _FakeMSSQL:
    def __init__(self) -> None:
        self.conn = object()

    def get_connection(self):
        conn = self.conn

        class _Ctx:
            def __enter__(self):
                return conn

            def __exit__(self, *_exc):
                return False

        return _Ctx()


def _install_codec(monkeypatch, rows: list[dict[str, Any]]) -> _FakeCodec:
    codec = _FakeCodec(rows)
    monkeypatch.setattr(akt_xml, "aktivitetsresultat_codec", codec)
    return codec


# ---------------------------------------------------------------------------
# Loader: same tuple as the inline parse
# ---------------------------------------------------------------------------


def test_loader_returns_the_inline_parse_tuple(monkeypatch, parser_crashes_for_one_row) -> None:
    rows = _fixture_rows()
    codec = _install_codec(monkeypatch, rows)
    mssql = _FakeMSSQL()

    expected = akt_xml._parse_xml_lossless_for_rows(rows, MagicMock())
    parsed, kontekst, _derived, errors = akt_xml.load_parsed_rows_and_derivations_from_archive(
        rows, mssql, MagicMock()
    )

    assert (parsed, kontekst, errors) == expected
    # The parent's timestamp is not stored; the loader hands it to the decode.
    assert any(k is not None and k.opdateret_tid is not None for k in kontekst)
    # The fixtures cover every error kind the count must reproduce.
    assert expected[2] >= 2
    assert codec.load_calls == [(mssql.conn, [row["OBJEKT_ID"] for row in rows])]


def test_loader_logs_parser_exceptions_like_the_inline_parse(
    monkeypatch, parser_crashes_for_one_row
) -> None:
    rows = [_row(_RAISES_FOR_OBJEKT_ID, FULL_XML)]
    _install_codec(monkeypatch, rows)
    inline_logger, archive_logger = MagicMock(), MagicMock()

    akt_xml._parse_xml_lossless_for_rows(rows, inline_logger)
    akt_xml.load_parsed_rows_and_derivations_from_archive(rows, _FakeMSSQL(), archive_logger)

    assert archive_logger.warning.call_args_list == inline_logger.warning.call_args_list
    assert len(archive_logger.warning.call_args_list) == 2


def test_loader_accepts_a_timestamp_read_back_as_text(monkeypatch) -> None:
    rows = [_row(9100, FULL_XML)]
    codec = _install_codec(monkeypatch, rows)
    codec.unpacked["9100"][0]["SRC_DW_TIMESTAMP_UPDATE"] = "2026-08-11 05:00:00.0000000"

    parsed, *_ = akt_xml.load_parsed_rows_and_derivations_from_archive(
        rows, _FakeMSSQL(), MagicMock()
    )

    assert parsed[0]


# ---------------------------------------------------------------------------
# Strict guard: missing or stale unpack fails, never parsed inline
# ---------------------------------------------------------------------------


def _fail_inline_parse(monkeypatch) -> None:
    def _no_inline(*_args, **_kwargs):
        raise AssertionError("the archive loader must never parse inline")

    monkeypatch.setattr(akt_xml, "_parse_xml_lossless_for_rows", _no_inline)


def test_guard_raises_on_missing_header(monkeypatch) -> None:
    rows = [_row(oid, FULL_XML) for oid in range(1, 9)] + [_row(9101, None)]
    codec = _install_codec(monkeypatch, rows)
    _fail_inline_parse(monkeypatch)
    for oid in ["2", "3", "4", "5", "6", "7", "9101"]:
        del codec.unpacked[oid]

    with pytest.raises(XmlArchiveNotReadyError) as excinfo:
        akt_xml.load_parsed_rows_and_derivations_from_archive(rows, _FakeMSSQL(), MagicMock())

    message = str(excinfo.value)
    assert message.startswith("7 aktivitetsresultat row(s) have no unpacked XML header")
    assert "OBJEKT_ID 2, 3, 4, 5, 6)" in message
    assert "9101" not in message
    assert "arc_aktivitetsresultat_xml_ifdb" in message


def test_guard_raises_on_stale_header(monkeypatch) -> None:
    rows = [_row(1, FULL_XML), _row(2, FULL_XML)]
    codec = _install_codec(monkeypatch, rows)
    _fail_inline_parse(monkeypatch)
    codec.unpacked["2"][0]["SRC_DW_TIMESTAMP_UPDATE"] = datetime(2026, 8, 10, 5, 0, 0)

    with pytest.raises(XmlArchiveNotReadyError, match=r"^1 .* stale .*OBJEKT_ID 2\)"):
        akt_xml.load_parsed_rows_and_derivations_from_archive(rows, _FakeMSSQL(), MagicMock())


def test_guard_requires_a_header_for_rows_without_xml(monkeypatch) -> None:
    rows = [_row(9101, None)]
    codec = _install_codec(monkeypatch, rows)
    codec.unpacked.clear()

    with pytest.raises(XmlArchiveNotReadyError, match="no unpacked XML header"):
        akt_xml.load_parsed_rows_and_derivations_from_archive(rows, _FakeMSSQL(), MagicMock())


def test_sfi_chunk_without_mssql_fails(monkeypatch) -> None:
    monkeypatch.setattr(akt_orchestrator, "_sfi_mode_enabled", lambda: True)

    with pytest.raises(RuntimeError, match="mssql_target_staging"):
        _transform(rows=[_row(1, FULL_XML)], mssql_target_staging=None, unified=True)


# ---------------------------------------------------------------------------
# Orchestrator: identical FHIR dicts from the archive and from the inline parse
# ---------------------------------------------------------------------------


class _FakeFhirDatabase:
    """Existing children resolve to deterministic ids, as a re-post would see them."""

    def resolve_identifier_values(self, *, resource_type, identifier_system, values, **_kw):
        return {
            value: str(uuid.uuid5(uuid.NAMESPACE_URL, f"{resource_type}|{value}"))
            for value in values
        }


def _transform(*, rows, mssql_target_staging, unified: bool):
    counter = itertools.count()
    resolved = ResolvedRefLookup(patient={}, encounter={}, episode={}, observation={})
    questionnaires: dict[str, dict] = {}
    catalog: dict[str, list] = {}
    routing_decisions: list[dict[str, str | None]] = []
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(uuid, "uuid4", lambda: uuid.UUID(int=next(counter)))
        # New resource ids are time- and random-based; pin both for the comparison.
        mp.setattr(
            resource_ids,
            "time",
            SimpleNamespace(time_ns=lambda: 1_786_000_000_000_000_000),
        )
        mp.setattr(
            resource_ids,
            "os",
            SimpleNamespace(urandom=lambda n: next(counter).to_bytes(n, "big")),
        )
        result = akt_orchestrator._transform_chunk(
            chunk=rows,
            context=MagicMock(),
            fhir_database=_FakeFhirDatabase(),
            resolved=resolved,
            udf_lookup={},
            speciale_lookup={},
            routing_resolver=_get_routing_resolver(None),
            routing_decisions=routing_decisions,
            sfi_catalog_sink=catalog,
            questionnaires_by_id=questionnaires,
            dirty_questionnaire_ids=[],
            unified_sfi_outputs=unified,
            mssql_target_staging=mssql_target_staging,
            read_xml_from_archive=True,
            logger=MagicMock(),
        )
    return result, questionnaires, catalog, routing_decisions


def _use_inline_parse(monkeypatch) -> None:
    """The pre-archive path: parse inline, no stored derivations."""

    def _inline(chunk, _mssql, logger):
        parsed, kontekst, errors = akt_xml._parse_xml_lossless_for_rows(chunk, logger)
        return parsed, kontekst, [None] * len(chunk), errors

    monkeypatch.setattr(akt_orchestrator, "load_parsed_rows_and_derivations_from_archive", _inline)


def _archive_and_inline(monkeypatch, rows, unified: bool):
    from_archive = _transform(rows=rows, mssql_target_staging=_FakeMSSQL(), unified=unified)
    with monkeypatch.context() as mp:
        _use_inline_parse(mp)
        inline = _transform(rows=rows, mssql_target_staging=SimpleNamespace(), unified=unified)
    return from_archive, inline


@pytest.mark.parametrize("unified", [True, False])
def test_orchestrator_dicts_identical_to_inline_parse(
    monkeypatch, parser_crashes_for_one_row, unified: bool
) -> None:
    rows = _fixture_rows()
    _install_codec(monkeypatch, rows)
    monkeypatch.setattr(akt_orchestrator, "_sfi_mode_enabled", lambda: True)

    from_archive, inline = _archive_and_inline(monkeypatch, rows, unified)

    (obs, proc, cond, qrs, parsed, errors), questionnaires, catalog, decisions = from_archive
    assert from_archive == inline
    # The comparison covers real output, not empty lists.
    assert obs and proc and cond and parsed and catalog and decisions
    if unified:
        assert qrs and questionnaires


def test_loader_returns_the_stored_derivations_per_row(monkeypatch) -> None:
    rows = _fixture_rows()
    _install_codec(monkeypatch, rows)

    parsed, _, derived, _ = akt_xml.load_parsed_rows_and_derivations_from_archive(
        rows, _FakeMSSQL(), MagicMock()
    )

    from DSI.oracle.ifdb_xml.aktivitetsresultat_derivations import derive_element

    checked = 0
    for row_dict, xml_rows, row_derivations in zip(rows, parsed, derived, strict=True):
        if not xml_rows:
            assert row_derivations is None
            continue
        for xml_row in xml_rows:
            assert row_derivations[xml_row] == derive_element(xml_row, row_dict["MODELLERINGSNAVN"])
            checked += 1
    assert checked > 10


def test_guard_raises_when_the_header_was_built_with_another_model_name(monkeypatch) -> None:
    rows = [_row(1, FULL_XML), _row(2, FULL_XML)]
    codec = _install_codec(monkeypatch, rows)
    codec.unpacked["2"][0]["_MODELLERINGSNAVN"] = "Other"

    with pytest.raises(XmlArchiveNotReadyError, match=r"another MODELLERINGSNAVN"):
        akt_xml.load_parsed_rows_and_derivations_from_archive(rows, _FakeMSSQL(), MagicMock())


def test_parents_without_stored_derivations_are_computed_while_building(monkeypatch) -> None:
    rows = _fixture_rows()
    codec = _install_codec(monkeypatch, rows)
    codec.perturb = lambda objekt_id, document: None if int(objekt_id) % 2 else document
    monkeypatch.setattr(akt_orchestrator, "_sfi_mode_enabled", lambda: True)

    from_archive, inline = _archive_and_inline(monkeypatch, rows, unified=True)

    assert from_archive == inline


def _replace_elements(**changes: Any) -> Callable[[Any, Any], Any]:
    """Perturb one stored field on every element row (``None`` values stay ``None``
    unless the change is a flag)."""

    def _perturb(_objekt_id, document):
        if document is None:
            return None
        elements = tuple(
            dataclasses.replace(
                e,
                **{
                    field: value
                    for field, value in changes.items()
                    if getattr(e, field) is not None or isinstance(value, bool)
                },
            )
            for e in document.elements
        )
        return dataclasses.replace(document, elements=elements)

    return _perturb


def _flip_value_bearing(_objekt_id, document):
    if document is None:
        return None
    return dataclasses.replace(document, has_value_bearing_rows=not document.has_value_bearing_rows)


@pytest.mark.parametrize(
    "perturb",
    [
        pytest.param(_replace_elements(sfi_code="Perturbed.code"), id="sfi_code"),
        pytest.param(_replace_elements(sfi_status="perturbed"), id="sfi_status"),
        pytest.param(_replace_elements(sfi_datatype="string"), id="sfi_datatype"),
        pytest.param(_replace_elements(is_sfi_datapoint=False), id="is_sfi_datapoint"),
        pytest.param(_replace_elements(sfi_unit="perturbed"), id="sfi_unit"),
        pytest.param(_replace_elements(sfi_path="perturbed/path"), id="sfi_path"),
        pytest.param(_replace_elements(is_value_carrying=False), id="is_value_carrying"),
        pytest.param(_replace_elements(is_numeric_sfi=False), id="is_numeric_sfi"),
        pytest.param(_replace_elements(xml_diagnosis_code="DX999"), id="xml_diagnosis_code"),
        pytest.param(_replace_elements(value_tillaegskode="VPH9999"), id="value_tillaegskode"),
        pytest.param(_flip_value_bearing, id="has_value_bearing_rows"),
    ],
)
def test_a_perturbed_stored_value_changes_the_output(monkeypatch, perturb) -> None:
    """The builders read the stored values: corrupting one shows up in the dicts."""
    rows = _fixture_rows()
    codec = _install_codec(monkeypatch, rows)
    codec.perturb = perturb
    monkeypatch.setattr(akt_orchestrator, "_sfi_mode_enabled", lambda: True)

    from_archive, inline = _archive_and_inline(monkeypatch, rows, unified=True)

    assert from_archive != inline
