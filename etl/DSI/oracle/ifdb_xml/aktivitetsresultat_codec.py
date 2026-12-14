# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Archive codec for the unpacked AKTIVITETSRESULTAT XML.

The archive tables hold exactly what ``parse_aktivitetsresultat_xml`` returns for
one parent row, so decoding the stored rows rebuilds dataclasses that compare
``==`` to a fresh parse. Three pieces make that hold:

``unpack_xml``
    Applies the FHIR worker's per-row semantics: no XML gives no rows and no
    kontekst, a parser exception gives an empty row list and no kontekst, and
    anything else is parsed with ``aktivitets_id`` derived from ``OBJEKT_ID``
    and ``opdateret_tid=None`` / ``dw_*=0`` on every dataclass. The parent's
    ``OPDATERET_TID`` is a column of the parent row, not of the XML, so it is
    left out here and stamped by ``decode``.
``encode``
    Turns the result into one header dict and one dict per row, keyed by the
    archive column names. Values keep their Python types: ``""`` stays ``""``,
    ``None`` stays ``None``; datetimes are stored as ``isoformat()`` text, which
    round-trips offset and microseconds exactly. A value that does not fit its
    column raises instead of being cut.
``decode``
    The inverse, with integrity checks on the stored shape (outcome, row count,
    contiguous ``ROW_SEQ``), so a partial or inconsistent archive fails loudly.

Beside the parser output, the archive stores values the FHIR builders derive
from it with pure functions (SFI code, datatype, unit and path, the value and
datapoint flags, the XML diagnosis code and the value supplement code). They
are computed at unpack time by ``aktivitetsresultat_derivations`` with the
builders' own functions and returned by ``decode_derivations`` as a separate
``DocumentDerivation``; the parser dataclasses are not extended. A parent whose
derivation raised stores the error instead, and the builders then compute the
values themselves.

Column layout: ``infrastructure/ddl/sources/ifdb/ifdb_aktivitetsresultat_xml.sql``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, fields, replace
from datetime import datetime
from typing import Any

from DSA.FHIR.utils.ifdb.aktivitetsresultat_identifiers import _build_aktivitets_id
from DSI.oracle.ifdb_xml.aktivitetsresultat_parser import (
    AktivitetskontekstRow,
    AktivitetsresultatRow,
    parse_aktivitetsresultat_xml,
)
from DSI.oracle.ifdb_xml.archive_sql import chunked, drop_rewritten, fetch_dicts, utf16_len
from utils.sql_safety import safe_table_ref

OUTCOME_NO_XML = "NO_XML"
OUTCOME_ERROR = "ERROR"
OUTCOME_PARSED = "PARSED"
_OUTCOMES = (OUTCOME_NO_XML, OUTCOME_ERROR, OUTCOME_PARSED)

HEADER_TABLE = "arc.ifdb_aktivitetsresultat_xml"
ELEMENT_TABLE = "arc.ifdb_aktivitetsresultat_xml_element"

# Dataclass fields the parser fills from its arguments, not from the XML. The
# worker never passes them, so they carry the parser defaults and are not stored.
_IDENTITY_FIELDS = frozenset(
    {"aktivitets_id", "opdateret_tid", "dw_id_audit_update", "dw_is_deleted"}
)

_INT_MIN, _INT_MAX = -(2**31), 2**31 - 1
_BIGINT_MIN, _BIGINT_MAX = -(2**63), 2**63 - 1

# Column kinds: "text" (NVARCHAR(n); n None = MAX), "int", "bigint", "datetime_text",
# "bit" (bool stored as 0/1).
_TEXT = "text"
_INT = "int"
_BIGINT = "bigint"
_DATETIME_TEXT = "datetime_text"
_BIT = "bit"


@dataclass(frozen=True)
class _Column:
    field: str
    column: str
    kind: str
    max_len: int | None = None


def _text(field: str, max_len: int | None, column: str | None = None) -> _Column:
    return _Column(field, column or field.upper(), _TEXT, max_len)


# Kontekst fields on the header (NULL when the outcome has no kontekst).
_KONTEKST_COLUMNS: tuple[_Column, ...] = tuple(
    col
    for prefix in ("oprettet", "aendret", "besluttet")
    for col in (
        _text(f"{prefix}_bruger", 4000),
        _text(f"{prefix}_pers_id", 4000),
        _text(f"{prefix}_rolle", 4000),
        _text(f"{prefix}_adm_enhed", 4000),
        _text(f"{prefix}_adm_enhed_id", 4000),
        _Column(f"{prefix}_tidspunkt", f"{prefix.upper()}_TIDSPUNKT", _DATETIME_TEXT, 64),
        _Column(f"{prefix}_tidsstempel", f"{prefix.upper()}_TIDSSTEMPEL", _BIGINT),
    )
) + (_text("status", 4000, "KONTEKST_STATUS"),)

# Element columns. Free text and the '#'-joined hierarchy strings are
# NVARCHAR(MAX); names, codes and ids are NVARCHAR(4000).
_ELEMENT_COLUMNS: tuple[_Column, ...] = (
    _Column("element_nummer", "ELEMENT_NUMMER", _INT),
    _Column("klynge_id", "KLYNGE_ID", _INT),
    _text("klynge_id_hierarki", None),
    _Column("klynge_niveau", "KLYNGE_NIVEAU", _INT),
    _text("klynge_navne", None),
    _text("klynge_ledetekster", None),
    _Column("klynge_parent_id", "KLYNGE_PARENT_ID", _INT),
    _Column("repetition_id", "REPETITION_ID", _INT),
    _text("repetition_id_hierarki", None),
    _Column("repetition_niveau", "REPETITION_NIVEAU", _INT),
    _text("hierarki", None),
    _text("overskrift", None),
    _text("ledetekst", None),
    _text("type", 4000),
    _text("kladde", 4000),
    _text("klynge_navn", 4000),
    _text("klynge_ledetekst", None),
    _text("klynge_valg_ledetekst", None),
    _text("klynge_type", 4000),
    _text("element_navn", 4000),
    _text("element_ledetekst", None),
    _text("element_vaerdi", None),
    _text("element_element_id", 4000),
    _text("element_kode", 4000),
    _text("element_original_kode", 4000),
    _text("element_administrativ_enhed_id", 4000),
    _text("element_pers_id", 4000),
    _text("element_type", 4000),
    _text("element_moid", 4000),
    _text("raekke_type", 4000),
    _Column("xml_status", "XML_STATUS", _INT),
    _text("xml_status_text", 4000),
)

# Derived values per element row (NULL when the parent's derivation failed).
# SFI_CODE, SFI_PATH and XML_DIAGNOSIS_CODE are built from MAX/4000 source text,
# so they are MAX; the others come from small fixed value sets.
_DERIVED_ELEMENT_COLUMNS: tuple[_Column, ...] = (
    _text("sfi_code", None),
    _text("sfi_status", 10),
    _text("sfi_datatype", 16),
    _Column("is_sfi_datapoint", "IS_SFI_DATAPOINT", _BIT),
    _text("sfi_unit", 16),
    _text("sfi_path", None),
    _Column("is_value_carrying", "IS_VALUE_CARRYING", _BIT),
    _Column("is_numeric_sfi", "IS_NUMERIC_SFI", _BIT),
    _text("xml_diagnosis_code", None),
    _text("value_tillaegskode", 16),
)
# Derived columns that are never NULL when the derivation succeeded.
_DERIVED_REQUIRED = frozenset(
    {"sfi_datatype", "is_sfi_datapoint", "is_value_carrying", "is_numeric_sfi"}
)

# Header: the parent MODELLERINGSNAVN the SFI codes were built with, the
# document-level value flag, and the derivation error (NULL when it succeeded).
_MODEL_NAME_COLUMN = _text("model_name", 512, "SFI_MODEL_NAME")
_HAS_VALUE_BEARING_COLUMN = _Column("has_value_bearing_rows", "HAS_VALUE_BEARING_ROWS", _BIT)
_DERIVATION_ERROR_COLUMN = "DERIVATION_ERROR"

# Header columns besides the kontekst fields. PARSE_ERROR and DERIVATION_ERROR
# are MAX: they carry exception texts of unknown length.
HEADER_COLUMNS: tuple[str, ...] = (
    "OBJEKT_ID",
    "AKTIVITETS_ID",
    "PARSE_OUTCOME",
    "PARSE_ERROR",
    "ROW_COUNT",
    *(c.column for c in _KONTEKST_COLUMNS),
    _MODEL_NAME_COLUMN.column,
    _HAS_VALUE_BEARING_COLUMN.column,
    _DERIVATION_ERROR_COLUMN,
)
ELEMENT_COLUMNS: tuple[str, ...] = (
    "OBJEKT_ID",
    "ROW_SEQ",
    *(c.column for c in _ELEMENT_COLUMNS),
    *(c.column for c in _DERIVED_ELEMENT_COLUMNS),
)

# The integer-valued columns of each table (BIT included as 0/1); the writer
# binds them as BIGINT.
HEADER_INT_COLUMNS: frozenset[str] = frozenset(
    {"AKTIVITETS_ID", "ROW_COUNT", _HAS_VALUE_BEARING_COLUMN.column}
    | {c.column for c in _KONTEKST_COLUMNS if c.kind == _BIGINT}
)
ELEMENT_INT_COLUMNS: frozenset[str] = frozenset(
    {"ROW_SEQ"}
    | {c.column for c in _ELEMENT_COLUMNS if c.kind == _INT}
    | {c.column for c in _DERIVED_ELEMENT_COLUMNS if c.kind == _BIT}
)


def _assert_layout_covers_dataclasses() -> None:
    """Fail at import if the parser gains a field the archive would silently drop."""
    for cls, cols in (
        (AktivitetsresultatRow, _ELEMENT_COLUMNS),
        (AktivitetskontekstRow, _KONTEKST_COLUMNS),
    ):
        stored = {f.name for f in fields(cls)} - _IDENTITY_FIELDS
        mapped = {c.field for c in cols}
        if stored != mapped:
            raise RuntimeError(
                f"{cls.__name__}: archive layout out of sync with the parser "
                f"(unmapped={sorted(stored - mapped)}, unknown={sorted(mapped - stored)})"
            )


_assert_layout_covers_dataclasses()


# ---------------------------------------------------------------------------
# Derived values
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ElementDerivation:
    """Pure derivations of one parsed row, as the FHIR builders compute them.

    ``sfi_code``/``sfi_status`` are set for Element and Selektion rows;
    ``sfi_unit``/``sfi_path`` only for rows that are SFI datapoints.
    """

    sfi_code: str | None
    sfi_status: str | None
    sfi_datatype: str
    is_sfi_datapoint: bool
    sfi_unit: str | None
    sfi_path: str | None
    is_value_carrying: bool
    is_numeric_sfi: bool
    xml_diagnosis_code: str | None
    value_tillaegskode: str | None

    def sfi(self) -> tuple[str, str]:
        """``(sfi_code, sfi_status)`` of an Element or Selektion row."""
        if self.sfi_code is None or self.sfi_status is None:
            raise ValueError("No stored SFI code: not an Element or Selektion row")
        return self.sfi_code, self.sfi_status

    def datapoint(self) -> tuple[str, str]:
        """``(sfi_unit, sfi_path)`` of a row that is an SFI datapoint."""
        if self.sfi_unit is None or self.sfi_path is None:
            raise ValueError("No stored SFI unit/path: the row is not an SFI datapoint")
        return self.sfi_unit, self.sfi_path


@dataclass(frozen=True, slots=True)
class DocumentDerivation:
    """Derivations of one parent: per row (in ``ROW_SEQ`` order) and per document."""

    model_name: str | None
    has_value_bearing_rows: bool
    elements: tuple[ElementDerivation, ...]


def _assert_derived_layout() -> None:
    mapped = {c.field for c in _DERIVED_ELEMENT_COLUMNS}
    declared = {f.name for f in fields(ElementDerivation)}
    if mapped != declared:
        raise RuntimeError(
            "ElementDerivation: archive layout out of sync "
            f"(unmapped={sorted(declared - mapped)}, unknown={sorted(mapped - declared)})"
        )


_assert_derived_layout()


class RowDerivations:
    """A parent's stored derivations, looked up by the parsed row object.

    Keyed by object identity, so a builder can look up the rows of any subset
    of the parent's row list it was handed. A row that is not one of the
    parent's rows raises ``KeyError`` rather than falling back to a recompute.
    """

    __slots__ = ("_by_row", "_rows", "has_value_bearing_rows", "model_name")

    def __init__(self, rows: Sequence[AktivitetsresultatRow], document: DocumentDerivation) -> None:
        if len(rows) != len(document.elements):
            raise ValueError(
                f"{len(rows)} parsed rows but {len(document.elements)} stored derivations"
            )
        self._rows = rows  # keeps the row objects alive while keyed by id()
        self._by_row = {id(row): d for row, d in zip(rows, document.elements, strict=True)}
        self.has_value_bearing_rows = document.has_value_bearing_rows
        self.model_name = document.model_name

    def __getitem__(self, row: AktivitetsresultatRow) -> ElementDerivation:
        return self._by_row[id(row)]


@dataclass(frozen=True)
class UnpackResult:
    """One parent row's parse outcome, exactly as the FHIR worker would see it.

    ``derived`` holds the pure derivations of the rows (``None`` when computing
    them raised; ``derivation_error`` then carries the message).
    """

    objekt_id: Any
    aktivitets_id: int | None
    outcome: str
    rows: list[AktivitetsresultatRow] | None
    kontekst: AktivitetskontekstRow | None
    parse_error: str | None
    model_name: str | None = None
    derived: DocumentDerivation | None = None
    derivation_error: str | None = None


def _parse(objekt_id: Any, xml: Any) -> UnpackResult:
    if not xml:
        return UnpackResult(objekt_id, None, OUTCOME_NO_XML, None, None, None)
    aktivitets_id = _build_aktivitets_id(objekt_id)
    try:
        rows, kontekst = parse_aktivitetsresultat_xml(
            xml_string=str(xml), aktivitets_id=aktivitets_id
        )
    except Exception as exc:
        return UnpackResult(
            objekt_id,
            aktivitets_id,
            OUTCOME_ERROR,
            [],
            None,
            f"XML parse error for aktivitets_id={aktivitets_id}: {exc}",
        )
    return UnpackResult(objekt_id, aktivitets_id, OUTCOME_PARSED, rows, kontekst, None)


def unpack_xml(objekt_id: Any, xml: Any, model_name: str | None = None) -> UnpackResult:
    """Parse one parent's XML with the FHIR worker's semantics and derive its values.

    ``model_name`` is the parent's ``MODELLERINGSNAVN``, which qualifies the SFI
    codes. Pure and picklable.
    """
    # Imported here: the derivations use the FHIR builders' own functions, and
    # the FHIR read path imports this module.
    from DSI.oracle.ifdb_xml.aktivitetsresultat_derivations import derive_document

    parsed = _parse(objekt_id, xml)
    try:
        derived = derive_document(parsed.rows, model_name)
    except Exception as exc:
        return replace(
            parsed,
            model_name=model_name,
            derivation_error=f"Derivation error for OBJEKT_ID={objekt_id}: {exc!r}",
        )
    return replace(parsed, model_name=model_name, derived=derived)


def unpack_task(task: tuple[int, Any, Any, Any]) -> tuple[int, UnpackResult]:
    """Process-pool worker: ``(index, objekt_id, xml, model_name)`` → ``(index, UnpackResult)``."""
    idx, objekt_id, xml, model_name = task
    return idx, unpack_xml(objekt_id, xml, model_name)


# ---------------------------------------------------------------------------
# Encode
# ---------------------------------------------------------------------------


def _check_int(value: Any, col: str, lo: int, hi: int) -> int:
    if type(value) is not int:
        raise TypeError(f"{col}: expected int, got {type(value).__name__}")
    if not lo <= value <= hi:
        raise ValueError(f"{col}: {value} does not fit the column")
    return value


def _encode_value(col: _Column, value: Any) -> Any:
    if value is None:
        return None
    if col.kind == _INT:
        return _check_int(value, col.column, _INT_MIN, _INT_MAX)
    if col.kind == _BIGINT:
        return _check_int(value, col.column, _BIGINT_MIN, _BIGINT_MAX)
    if col.kind == _BIT:
        if type(value) is not bool:
            raise TypeError(f"{col.column}: expected bool, got {type(value).__name__}")
        return int(value)
    if col.kind == _DATETIME_TEXT:
        if not isinstance(value, datetime):
            raise TypeError(f"{col.column}: expected datetime, got {type(value).__name__}")
        value = value.isoformat()
    elif not isinstance(value, str):
        raise TypeError(f"{col.column}: expected str, got {type(value).__name__}")
    if col.max_len is not None and utf16_len(value) > col.max_len:
        raise ValueError(
            f"{col.column}: value of {utf16_len(value)} UTF-16 units exceeds "
            f"NVARCHAR({col.max_len})"
        )
    return value


def encode(result: UnpackResult) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Header dict and element dicts keyed by archive column name (no dw_* columns)."""
    if result.outcome not in _OUTCOMES:
        raise ValueError(f"Unknown outcome {result.outcome!r}")
    rows = result.rows
    if result.outcome == OUTCOME_NO_XML:
        if rows is not None or result.kontekst is not None:
            raise ValueError("NO_XML carries neither rows nor kontekst")
    elif result.outcome == OUTCOME_ERROR:
        if rows != [] or result.kontekst is not None:
            raise ValueError("ERROR carries an empty row list and no kontekst")
    elif rows is None or result.kontekst is None:
        raise ValueError("PARSED carries rows and kontekst")

    header: dict[str, Any] = {
        "OBJEKT_ID": result.objekt_id,
        "AKTIVITETS_ID": (
            None
            if result.aktivitets_id is None
            else _check_int(result.aktivitets_id, "AKTIVITETS_ID", _BIGINT_MIN, _BIGINT_MAX)
        ),
        "PARSE_OUTCOME": result.outcome,
        "PARSE_ERROR": result.parse_error,
        "ROW_COUNT": len(rows) if rows else 0,
    }
    kontekst = result.kontekst
    for col in _KONTEKST_COLUMNS:
        header[col.column] = (
            None if kontekst is None else _encode_value(col, getattr(kontekst, col.field))
        )
    if kontekst is not None:
        _check_identity(kontekst, result.aktivitets_id)

    derived = result.derived
    if (derived is None) == (result.derivation_error is None):
        raise ValueError("Exactly one of derived and derivation_error must be set")
    if derived is not None and len(derived.elements) != len(rows or ()):
        raise ValueError("derived carries one entry per parsed row")
    header[_MODEL_NAME_COLUMN.column] = _encode_value(_MODEL_NAME_COLUMN, result.model_name)
    header[_HAS_VALUE_BEARING_COLUMN.column] = (
        None
        if derived is None
        else _encode_value(_HAS_VALUE_BEARING_COLUMN, derived.has_value_bearing_rows)
    )
    header[_DERIVATION_ERROR_COLUMN] = result.derivation_error

    elements: list[dict[str, Any]] = []
    for seq, row in enumerate(rows or ()):
        _check_identity(row, result.aktivitets_id)
        element: dict[str, Any] = {"OBJEKT_ID": result.objekt_id, "ROW_SEQ": seq}
        for col in _ELEMENT_COLUMNS:
            element[col.column] = _encode_value(col, getattr(row, col.field))
        row_derived = None if derived is None else derived.elements[seq]
        for col in _DERIVED_ELEMENT_COLUMNS:
            element[col.column] = (
                None if row_derived is None else _encode_value(col, getattr(row_derived, col.field))
            )
        elements.append(element)
    return header, elements


def _check_identity(obj: Any, aktivitets_id: int | None) -> None:
    """The identity fields are not stored; refuse to encode values decode cannot rebuild."""
    if (obj.aktivitets_id, obj.opdateret_tid, obj.dw_id_audit_update, obj.dw_is_deleted) != (
        aktivitets_id,
        None,
        0,
        0,
    ):
        raise ValueError(
            f"{type(obj).__name__}: identity fields differ from the worker's "
            f"(aktivitets_id={aktivitets_id}, opdateret_tid=None, dw_*=0)"
        )


# ---------------------------------------------------------------------------
# Decode
# ---------------------------------------------------------------------------


def _decode_value(col: _Column, value: Any) -> Any:
    if value is None:
        return None
    if col.kind == _BIT:
        # The driver reads BIT back as bool; accept a plain 0/1 as well.
        if isinstance(value, bool):
            return value
        if type(value) is int and value in (0, 1):
            return bool(value)
        raise TypeError(f"{col.column}: expected a bit, got {value!r}")
    if col.kind in (_INT, _BIGINT):
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"{col.column}: expected an integer, got {type(value).__name__}")
        return value
    if not isinstance(value, str):
        raise TypeError(f"{col.column}: expected str, got {type(value).__name__}")
    if col.kind == _DATETIME_TEXT:
        return datetime.fromisoformat(value)
    return value


def decode(
    header: Mapping[str, Any],
    elements: Sequence[Mapping[str, Any]],
    opdateret_tid: datetime | None = None,
) -> tuple[list[AktivitetsresultatRow] | None, AktivitetskontekstRow | None]:
    """Rebuild ``(rows, kontekst)`` exactly as the FHIR worker produced them.

    ``opdateret_tid`` is the parent row's own timestamp. It is not stored: the
    reader passes the value it would have handed the parser, and it is stamped
    on every dataclass as the parser does.
    """
    outcome = header["PARSE_OUTCOME"]
    objekt_id = header["OBJEKT_ID"]
    if outcome not in _OUTCOMES:
        raise ValueError(f"OBJEKT_ID={objekt_id}: unknown PARSE_OUTCOME {outcome!r}")
    if outcome == OUTCOME_NO_XML:
        if elements:
            raise ValueError(f"OBJEKT_ID={objekt_id}: NO_XML header with element rows")
        return None, None
    if outcome == OUTCOME_ERROR:
        if elements:
            raise ValueError(f"OBJEKT_ID={objekt_id}: ERROR header with element rows")
        return [], None

    aktivitets_id = header["AKTIVITETS_ID"]
    if isinstance(aktivitets_id, bool) or not isinstance(aktivitets_id, int):
        raise TypeError(f"OBJEKT_ID={objekt_id}: AKTIVITETS_ID is {aktivitets_id!r}")

    ordered = sorted(elements, key=lambda e: e["ROW_SEQ"])
    seqs = [e["ROW_SEQ"] for e in ordered]
    if seqs != list(range(header["ROW_COUNT"])):
        raise ValueError(
            f"OBJEKT_ID={objekt_id}: expected {header['ROW_COUNT']} element rows with "
            f"ROW_SEQ 0..n-1, found {len(seqs)}"
        )

    kontekst = AktivitetskontekstRow(
        aktivitets_id=aktivitets_id,
        opdateret_tid=opdateret_tid,
        dw_id_audit_update=0,
        dw_is_deleted=0,
        **{c.field: _decode_value(c, header[c.column]) for c in _KONTEKST_COLUMNS},
    )
    rows = [
        AktivitetsresultatRow(
            aktivitets_id=aktivitets_id,
            opdateret_tid=opdateret_tid,
            dw_id_audit_update=0,
            dw_is_deleted=0,
            **{c.field: _decode_value(c, e[c.column]) for c in _ELEMENT_COLUMNS},
        )
        for e in ordered
    ]
    return rows, kontekst


def decode_derivations(
    header: Mapping[str, Any], elements: Sequence[Mapping[str, Any]]
) -> DocumentDerivation | None:
    """The stored derivations of one parent; ``None`` when its derivation failed.

    Elements are ordered by ``ROW_SEQ`` like ``decode``; call ``decode`` first
    for the shape checks. A required value that is NULL although the
    derivation succeeded fails loudly.
    """
    objekt_id = header["OBJEKT_ID"]
    if header[_DERIVATION_ERROR_COLUMN] is not None:
        return None
    has_value_bearing = _decode_value(
        _HAS_VALUE_BEARING_COLUMN, header[_HAS_VALUE_BEARING_COLUMN.column]
    )
    if has_value_bearing is None:
        raise ValueError(f"OBJEKT_ID={objekt_id}: HAS_VALUE_BEARING_ROWS is NULL")
    derived: list[ElementDerivation] = []
    for e in sorted(elements, key=lambda e: e["ROW_SEQ"]):
        values = {c.field: _decode_value(c, e[c.column]) for c in _DERIVED_ELEMENT_COLUMNS}
        missing = sorted(f for f in _DERIVED_REQUIRED if values[f] is None)
        if missing:
            raise ValueError(
                f"OBJEKT_ID={objekt_id} ROW_SEQ={e['ROW_SEQ']}: derived values {missing} are NULL"
            )
        derived.append(ElementDerivation(**values))
    return DocumentDerivation(
        model_name=_decode_value(_MODEL_NAME_COLUMN, header[_MODEL_NAME_COLUMN.column]),
        has_value_bearing_rows=has_value_bearing,
        elements=tuple(derived),
    )


# ---------------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------------


# A parent whose parser output does not fit the columns: only this header is stored,
# and the reader parses the parent's XML itself.
OUTCOME_NOT_STORED = "NOT_STORED"


def not_stored_header(objekt_id: Any) -> dict[str, Any]:
    """The header of a parent whose output cannot be stored."""
    header: dict[str, Any] = dict.fromkeys(HEADER_COLUMNS)
    header.update({"OBJEKT_ID": objekt_id, "PARSE_OUTCOME": OUTCOME_NOT_STORED, "ROW_COUNT": 0})
    return header


def load_unpacked(
    conn: Any, objekt_ids: Sequence[Any]
) -> dict[Any, tuple[dict[str, Any], list[dict[str, Any]]]]:
    """Fetch the archived header and element rows for ``objekt_ids``.

    Returns ``{OBJEKT_ID: (header, elements)}`` for the ids that have a header;
    a missing id is absent from the result. Keys are the ``OBJEKT_ID`` values as
    stored, which are the parent's own ``OBJEKT_ID`` strings
    (``arc.ifdb_aktivitetsresultat`` keys on NVARCHAR(50)), so pass the values
    exactly as read from the parent rows. Header dicts include
    ``SRC_DW_TIMESTAMP_UPDATE`` and ``dw_is_deleted``. A parent
    rewritten while it is read is left out, so its header and child rows are always
    one version. Read-only; ids are sent in chunks of at most 1000 parameters.
    """
    ids = list(dict.fromkeys(objekt_ids))
    result: dict[Any, tuple[dict[str, Any], list[dict[str, Any]]]] = {}
    if not ids:
        return result
    header_cols = ", ".join(
        f"[{c}]" for c in (*HEADER_COLUMNS, "SRC_DW_TIMESTAMP_UPDATE", "dw_is_deleted")
    )
    element_cols = ", ".join(f"[{c}]" for c in ELEMENT_COLUMNS)
    cursor = conn.cursor()
    try:
        for chunk in chunked(ids):
            placeholders = ", ".join("?" * len(chunk))
            for header in fetch_dicts(
                cursor,
                f"SELECT {header_cols} FROM {safe_table_ref(HEADER_TABLE)} "
                f"WHERE [OBJEKT_ID] IN ({placeholders})",
                chunk,
            ):
                result[header["OBJEKT_ID"]] = (header, [])
            for element in fetch_dicts(
                cursor,
                f"SELECT {element_cols} FROM {safe_table_ref(ELEMENT_TABLE)} "
                f"WHERE [OBJEKT_ID] IN ({placeholders}) ORDER BY [OBJEKT_ID], [ROW_SEQ]",
                chunk,
            ):
                entry = result.get(element["OBJEKT_ID"])
                if entry is not None:
                    entry[1].append(element)
            drop_rewritten(cursor, HEADER_TABLE, chunk, result)
    finally:
        cursor.close()
    return result
