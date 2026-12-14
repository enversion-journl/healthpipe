# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Archive codec for the unpacked RIS_YDELSE XML.

The FHIR builders call three parser functions on ``arc.ifdb_ris_ydelse.XML``:
``extract_ris_services_from_xml``, ``extract_ris_row_fields`` and
``ris_xml_is_malformed``. Their return values do not depend on ``objekt_id`` or
``context``; those two only shape what is logged (``context.log.warning``) and,
with ``strict_source_validation=True``, the text of the ``ValueError`` raised for
missing or invalid XML. The archive therefore stores, per parent row:

- the services list and the row-fields dict exactly as returned,
- the malformed flag,
- the warning each function logs and the strict-mode error, captured from the
  parser itself with a placeholder in place of ``objekt_id``.

``RisYdelseXml`` (the decoded record) answers the same three calls for any
``objekt_id`` / ``context`` / ``strict_source_validation`` a caller passes, with
the same return value, the same warning text and the same error text as the
parser. Nothing about the XML is re-derived here: every stored value comes from
a parser call.

``unpack_ris_xml``
    Calls the parser functions on one parent's XML.
``encode``
    One header dict, one dict per service and one per tillaegskode, keyed by the
    archive column names. ``""`` stays ``""`` and ``None`` stays ``None``; a key
    the parser leaves out of the row-fields dict is stored as NULL, which is
    unambiguous because the parser never returns a ``None`` value. An unexpected
    shape (a new key, a non-``str`` value) raises instead of being dropped.
``decode``
    The inverse, with integrity checks (outcome, counts, contiguous sequence
    numbers), rebuilding dicts in the parser's key order.

Column layout: ``infrastructure/ddl/sources/ifdb/ifdb_ris_ydelse_xml*.sql``.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, cast

from DSI.oracle.ifdb_xml.archive_sql import chunked, drop_rewritten, fetch_dicts
from DSI.oracle.ifdb_xml.ris_ydelse_parser import (
    extract_ris_row_fields,
    extract_ris_services_from_xml,
    ris_xml_is_malformed,
    str_or_none,
)
from utils.sql_safety import safe_table_ref

OUTCOME_NO_XML = "NO_XML"
OUTCOME_MALFORMED = "MALFORMED"
OUTCOME_PARSED = "PARSED"
_OUTCOMES = (OUTCOME_NO_XML, OUTCOME_MALFORMED, OUTCOME_PARSED)

HEADER_TABLE = "arc.ifdb_ris_ydelse_xml"
SERVICE_TABLE = "arc.ifdb_ris_ydelse_xml_service"
TILLAEGSKODE_TABLE = "arc.ifdb_ris_ydelse_xml_service_tillaegskode"

# Stands in for objekt_id while the parser runs, so a captured message can be
# replayed for whatever objekt_id a caller passes later.
OBJEKT_ID_PLACEHOLDER = "⁣OBJEKT_ID⁣"

_INT_MIN, _INT_MAX = -(2**31), 2**31 - 1

# Service dict keys, in the parser's order.
_SERVICE_KEYS = ("element_nummer", "primary_code", "tillaegskoder")

# Row-fields layout, in the parser's insertion order: (dict key, column) for the
# flat values, (dict key, ((sub key, column), ...)) for the nested blocks.
_FLAT_FIELDS: tuple[tuple[str, str], ...] = (
    ("diagnose_kode", "DIAGNOSE_KODE"),
    ("diagnose_type", "DIAGNOSE_TYPE"),
    ("rekvisition_start", "REKVISITION_START"),
    ("prioritet", "PRIORITET"),
)
_ORG_KEYS = ("institution", "afdeling", "type")
_NESTED_FIELDS: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = (
    ("rekvirent", tuple((k, f"REKVIRENT_{k.upper()}") for k in _ORG_KEYS)),
    ("producent", tuple((k, f"PRODUCENT_{k.upper()}") for k in _ORG_KEYS)),
    (
        "kontakt",
        tuple(
            (k, f"KONTAKT_{k.upper()}")
            for k in (
                "starttidspunkt",
                "type",
                "henvisningsmaade",
                "afslutningsmaade",
                "psykiatrisk",
                "behandlingsansvarlig_institution",
                "behandlingsansvarlig_afdeling",
            )
        ),
    ),
)
# Row-field keys in the parser's order: the flat fields come before the nested blocks.
_ROW_FIELD_ORDER = (*(k for k, _ in _FLAT_FIELDS), *(k for k, _ in _NESTED_FIELDS))
ROW_FIELD_COLUMNS: tuple[str, ...] = (
    *(c for _, c in _FLAT_FIELDS),
    *(c for _, subs in _NESTED_FIELDS for _, c in subs),
)

HEADER_COLUMNS: tuple[str, ...] = (
    "OBJEKT_ID",
    "PARSE_OUTCOME",
    "IS_MALFORMED",
    "PARSE_ERROR",
    "STRICT_ERROR",
    "SERVICES_WARNING",
    "ROW_FIELDS_WARNING",
    "SERVICE_COUNT",
    *ROW_FIELD_COLUMNS,
)
SERVICE_COLUMNS: tuple[str, ...] = (
    "OBJEKT_ID",
    "SERVICE_SEQ",
    "ELEMENT_NUMMER",
    "PRIMARY_CODE",
    "TILLAEGSKODE_COUNT",
)
TILLAEGSKODE_COLUMNS: tuple[str, ...] = ("OBJEKT_ID", "SERVICE_SEQ", "SEQ", "TILLAEGSKODE")

# Integer-valued columns; the writer binds them as BIGINT.
HEADER_INT_COLUMNS: frozenset[str] = frozenset({"IS_MALFORMED", "SERVICE_COUNT"})
SERVICE_INT_COLUMNS: frozenset[str] = frozenset(
    {"SERVICE_SEQ", "ELEMENT_NUMMER", "TILLAEGSKODE_COUNT"}
)
TILLAEGSKODE_INT_COLUMNS: frozenset[str] = frozenset({"SERVICE_SEQ", "SEQ"})


class _CapturedLog:
    """Stand-in for ``context.log``: keeps what the parser logs."""

    def __init__(self) -> None:
        self.messages: list[str] = []

    def warning(self, message: str) -> None:
        self.messages.append(message)


class _CaptureContext:
    def __init__(self) -> None:
        self.log = _CapturedLog()


@dataclass(frozen=True)
class RisUnpackResult:
    """One parent row's parser output, as stored in the archive."""

    objekt_id: Any
    outcome: str
    is_malformed: bool
    xml_error: str | None
    strict_error: str | None
    services_warning: str | None
    row_fields_warning: str | None
    services: list[dict[str, Any]]
    row_fields: dict[str, Any]

    @property
    def parse_error(self) -> str | None:
        """Log line for a malformed XML (the unpack asset logs the first few)."""
        if self.xml_error is None:
            return None
        return f"RIS_YDELSE OBJEKT_ID={self.objekt_id}: invalid XML: {self.xml_error}"


def _single_message(messages: list[str], what: str) -> str | None:
    """The one message a parser call logged (None when it logged nothing)."""
    if not messages:
        return None
    if len(messages) > 1:
        raise ValueError(f"{what}: parser logged {len(messages)} warnings, expected at most one")
    return _check_template(messages[0], what)


def _check_template(message: str, what: str) -> str:
    if message.count(OBJEKT_ID_PLACEHOLDER) != 1:
        raise ValueError(f"{what}: message does not carry objekt_id exactly once: {message!r}")
    return message


def unpack_ris_xml(objekt_id: Any, xml: Any) -> RisUnpackResult:
    """Run the parser functions on one parent's XML; pure and picklable.

    Exceptions other than the parser's own strict-mode ``ValueError`` propagate:
    the FHIR builders would not survive them either, so the unpack fails loudly.
    """
    services_ctx: Any = _CaptureContext()
    services = extract_ris_services_from_xml(
        xml, objekt_id=OBJEKT_ID_PLACEHOLDER, context=services_ctx
    )
    row_fields_ctx: Any = _CaptureContext()
    row_fields = extract_ris_row_fields(
        xml, objekt_id=OBJEKT_ID_PLACEHOLDER, context=row_fields_ctx
    )
    is_malformed = ris_xml_is_malformed(xml)

    strict_error: str | None = None
    xml_error: str | None = None
    try:
        strict_services = extract_ris_services_from_xml(
            xml, objekt_id=OBJEKT_ID_PLACEHOLDER, strict_source_validation=True
        )
    except ValueError as exc:
        strict_error = _check_template(str(exc), "strict error")
        if exc.__cause__ is not None:
            xml_error = str(exc.__cause__)
    else:
        if strict_services != services:
            raise ValueError("strict and tolerant parse disagree on a well-formed XML")

    if str_or_none(xml) is None:
        outcome = OUTCOME_NO_XML
    elif is_malformed:
        outcome = OUTCOME_MALFORMED
    else:
        outcome = OUTCOME_PARSED
    if (strict_error is not None) != (outcome != OUTCOME_PARSED) or (
        (xml_error is not None) != is_malformed
    ):
        raise ValueError(
            f"inconsistent parser outcome: outcome={outcome}, malformed={is_malformed}, "
            f"strict_error={strict_error is not None}, xml_error={xml_error is not None}"
        )

    return RisUnpackResult(
        objekt_id=objekt_id,
        outcome=outcome,
        is_malformed=is_malformed,
        xml_error=xml_error,
        strict_error=strict_error,
        services_warning=_single_message(services_ctx.log.messages, "services warning"),
        row_fields_warning=_single_message(row_fields_ctx.log.messages, "row-fields warning"),
        services=services,
        row_fields=row_fields,
    )


def unpack_task(task: tuple[int, Any, Any]) -> tuple[int, RisUnpackResult]:
    """Process-pool worker: ``(index, objekt_id, xml)`` → ``(index, RisUnpackResult)``."""
    idx, objekt_id, xml = task
    return idx, unpack_ris_xml(objekt_id, xml)


# ---------------------------------------------------------------------------
# Encode
# ---------------------------------------------------------------------------


def _check_str(value: Any, what: str) -> str:
    if type(value) is not str:
        raise TypeError(f"{what}: expected str, got {type(value).__name__}")
    return value


def _check_int(value: Any, what: str) -> int:
    if type(value) is not int:
        raise TypeError(f"{what}: expected int, got {type(value).__name__}")
    if not _INT_MIN <= value <= _INT_MAX:
        raise ValueError(f"{what}: {value} does not fit INT")
    return value


def _encode_row_fields(row_fields: Mapping[str, Any]) -> dict[str, Any]:
    if type(row_fields) is not dict:
        raise TypeError(f"row fields: expected dict, got {type(row_fields).__name__}")
    unknown = set(row_fields) - set(_ROW_FIELD_ORDER)
    if unknown:
        raise ValueError(f"row fields: keys the archive does not store: {sorted(unknown)}")
    if list(row_fields) != [k for k in _ROW_FIELD_ORDER if k in row_fields]:
        raise ValueError(f"row fields: unexpected key order {list(row_fields)}")
    columns: dict[str, Any] = {}
    for key, column in _FLAT_FIELDS:
        value = row_fields.get(key)
        if key in row_fields and value is None:
            raise ValueError(f"{key}: None values are not stored")
        columns[column] = None if value is None else _check_str(value, key)
    for key, subs in _NESTED_FIELDS:
        block = row_fields.get(key)
        if block is None:
            columns.update({column: None for _, column in subs})
            continue
        if type(block) is not dict or not block:
            raise ValueError(f"{key}: expected a non-empty dict, got {block!r}")
        sub_order = [s for s, _ in subs]
        if set(block) - set(sub_order):
            raise ValueError(f"{key}: keys the archive does not store: {sorted(block)}")
        if list(block) != [s for s in sub_order if s in block]:
            raise ValueError(f"{key}: unexpected key order {list(block)}")
        for sub, column in subs:
            value = block.get(sub)
            if sub in block and value is None:
                raise ValueError(f"{key}.{sub}: None values are not stored")
            columns[column] = None if value is None else _check_str(value, f"{key}.{sub}")
    return columns


def encode(
    result: RisUnpackResult,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    """Header, service and tillaegskode dicts keyed by archive column (no dw_* columns)."""
    if result.outcome not in _OUTCOMES:
        raise ValueError(f"Unknown outcome {result.outcome!r}")
    if result.outcome != OUTCOME_PARSED and (result.services or result.row_fields):
        raise ValueError(f"{result.outcome} carries neither services nor row fields")
    if type(result.services) is not list:
        raise TypeError("services: expected list")

    header: dict[str, Any] = {
        "OBJEKT_ID": result.objekt_id,
        "PARSE_OUTCOME": result.outcome,
        "IS_MALFORMED": int(result.is_malformed),
        "PARSE_ERROR": result.xml_error,
        "STRICT_ERROR": result.strict_error,
        "SERVICES_WARNING": result.services_warning,
        "ROW_FIELDS_WARNING": result.row_fields_warning,
        "SERVICE_COUNT": len(result.services),
        **_encode_row_fields(result.row_fields),
    }
    services: list[dict[str, Any]] = []
    tillaeg: list[dict[str, Any]] = []
    for seq, service in enumerate(result.services):
        if type(service) is not dict or tuple(service) != _SERVICE_KEYS:
            raise ValueError(f"service {seq}: unexpected shape {service!r}")
        primary_code = service["primary_code"]
        koder = service["tillaegskoder"]
        if type(koder) is not list:
            raise TypeError(f"service {seq}: tillaegskoder is {type(koder).__name__}")
        services.append(
            {
                "OBJEKT_ID": result.objekt_id,
                "SERVICE_SEQ": seq,
                "ELEMENT_NUMMER": _check_int(service["element_nummer"], "element_nummer"),
                "PRIMARY_CODE": (
                    None if primary_code is None else _check_str(primary_code, "primary_code")
                ),
                "TILLAEGSKODE_COUNT": len(koder),
            }
        )
        tillaeg.extend(
            {
                "OBJEKT_ID": result.objekt_id,
                "SERVICE_SEQ": seq,
                "SEQ": kode_seq,
                "TILLAEGSKODE": _check_str(kode, "tillaegskode"),
            }
            for kode_seq, kode in enumerate(koder)
        )
    return header, services, tillaeg


# ---------------------------------------------------------------------------
# Decode
# ---------------------------------------------------------------------------


def _replay(template: str, objekt_id: Any) -> str:
    return template.replace(OBJEKT_ID_PLACEHOLDER, f"{objekt_id}")


@dataclass(frozen=True)
class RisYdelseXml:
    """One parent's unpacked XML; answers the parser calls the FHIR builders make."""

    is_malformed: bool
    strict_error: str | None
    services_warning: str | None
    row_fields_warning: str | None
    service_groups: tuple[dict[str, Any], ...]
    fields: dict[str, Any]

    def services(
        self,
        *,
        objekt_id: Any,
        context: Any = None,
        strict_source_validation: bool = False,
    ) -> list[dict[str, Any]]:
        """Same result, warning and error as ``extract_ris_services_from_xml``."""
        if strict_source_validation and self.strict_error is not None:
            raise ValueError(_replay(self.strict_error, objekt_id))
        if context is not None and self.services_warning is not None:
            context.log.warning(_replay(self.services_warning, objekt_id))
        return copy.deepcopy(list(self.service_groups))

    def row_fields(self, *, objekt_id: Any, context: Any = None) -> dict[str, Any]:
        """Same result and warning as ``extract_ris_row_fields``."""
        if context is not None and self.row_fields_warning is not None:
            context.log.warning(_replay(self.row_fields_warning, objekt_id))
        return copy.deepcopy(self.fields)


def _decode_row_fields(header: Mapping[str, Any]) -> dict[str, Any]:
    fields: dict[str, Any] = {}
    for key, column in _FLAT_FIELDS:
        if header[column] is not None:
            fields[key] = header[column]
    for key, subs in _NESTED_FIELDS:
        block = {sub: header[column] for sub, column in subs if header[column] is not None}
        if block:
            fields[key] = block
    return fields


def _contiguous(rows: Sequence[Mapping[str, Any]], key: str, count: int, what: str) -> list:
    ordered = sorted(rows, key=lambda r: r[key])
    if [r[key] for r in ordered] != list(range(count)):
        raise ValueError(f"{what}: expected {count} rows with {key} 0..n-1, found {len(ordered)}")
    return ordered


def decode(
    header: Mapping[str, Any],
    services: Sequence[Mapping[str, Any]],
    tillaegskoder: Sequence[Mapping[str, Any]],
) -> RisYdelseXml:
    """Rebuild the parser output for one parent from its archived rows."""
    objekt_id = header["OBJEKT_ID"]
    outcome = header["PARSE_OUTCOME"]
    if outcome not in _OUTCOMES:
        raise ValueError(f"OBJEKT_ID={objekt_id}: unknown PARSE_OUTCOME {outcome!r}")
    is_malformed = bool(header["IS_MALFORMED"])
    if is_malformed != (outcome == OUTCOME_MALFORMED):
        raise ValueError(f"OBJEKT_ID={objekt_id}: IS_MALFORMED disagrees with {outcome}")
    if (header["STRICT_ERROR"] is None) != (outcome == OUTCOME_PARSED):
        raise ValueError(f"OBJEKT_ID={objekt_id}: STRICT_ERROR disagrees with {outcome}")

    what = f"OBJEKT_ID={objekt_id}"
    ordered = _contiguous(services, "SERVICE_SEQ", header["SERVICE_COUNT"], f"{what} services")
    by_service: dict[int, list[Mapping[str, Any]]] = {}
    for row in tillaegskoder:
        by_service.setdefault(row["SERVICE_SEQ"], []).append(row)
    if set(by_service) - set(range(len(ordered))):
        raise ValueError(f"{what}: tillaegskoder for a service that is not stored")

    groups: list[dict[str, Any]] = []
    for service in ordered:
        seq = service["SERVICE_SEQ"]
        koder = _contiguous(
            by_service.get(seq, []),
            "SEQ",
            service["TILLAEGSKODE_COUNT"],
            f"{what} service {seq} tillaegskoder",
        )
        groups.append(
            {
                "element_nummer": service["ELEMENT_NUMMER"],
                "primary_code": service["PRIMARY_CODE"],
                "tillaegskoder": [k["TILLAEGSKODE"] for k in koder],
            }
        )
    fields = _decode_row_fields(header)
    if outcome != OUTCOME_PARSED and (groups or fields):
        raise ValueError(f"{what}: {outcome} header with services or row fields")
    return RisYdelseXml(
        is_malformed=is_malformed,
        strict_error=header["STRICT_ERROR"],
        services_warning=header["SERVICES_WARNING"],
        row_fields_warning=header["ROW_FIELDS_WARNING"],
        service_groups=tuple(groups),
        fields=fields,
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
    header.update(
        {
            "OBJEKT_ID": objekt_id,
            "PARSE_OUTCOME": OUTCOME_NOT_STORED,
            "IS_MALFORMED": 0,
            "SERVICE_COUNT": 0,
        }
    )
    return header


UnpackedRows = tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]


def load_unpacked(conn: Any, objekt_ids: Sequence[Any]) -> dict[Any, UnpackedRows]:
    """Fetch the archived rows for ``objekt_ids``: ``{OBJEKT_ID: (header, services, koder)}``.

    Ids without a header are absent from the result. Keys are the stored
    ``OBJEKT_ID`` values, i.e. the parent's own NVARCHAR(50) strings, so pass the
    values exactly as read from ``arc.ifdb_ris_ydelse``. Header dicts include
    ``SRC_DW_TIMESTAMP_UPDATE`` and ``dw_is_deleted``. A parent
    rewritten while it is read is left out, so its header and child rows are always
    one version. Read-only; ids are sent in chunks of at most 1000 parameters.
    """
    ids = list(dict.fromkeys(objekt_ids))
    result: dict[Any, UnpackedRows] = {}
    if not ids:
        return result
    header_cols = ", ".join(
        f"[{c}]" for c in (*HEADER_COLUMNS, "SRC_DW_TIMESTAMP_UPDATE", "dw_is_deleted")
    )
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
                result[header["OBJEKT_ID"]] = (header, [], [])
            for slot, table, columns, order in (
                (1, SERVICE_TABLE, SERVICE_COLUMNS, "[SERVICE_SEQ]"),
                (2, TILLAEGSKODE_TABLE, TILLAEGSKODE_COLUMNS, "[SERVICE_SEQ], [SEQ]"),
            ):
                col_list = ", ".join(f"[{c}]" for c in columns)
                for row in fetch_dicts(
                    cursor,
                    f"SELECT {col_list} FROM {safe_table_ref(table)} "
                    f"WHERE [OBJEKT_ID] IN ({placeholders}) ORDER BY [OBJEKT_ID], {order}",
                    chunk,
                ):
                    entry = result.get(row["OBJEKT_ID"])
                    if entry is not None:
                        cast("list[dict[str, Any]]", entry[slot]).append(row)
            drop_rewritten(cursor, HEADER_TABLE, chunk, result)
    finally:
        cursor.close()
    return result


# ---------------------------------------------------------------------------
# Inline counterpart
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class InlineRisYdelseXml:
    """The same interface as ``RisYdelseXml``, answered by parsing the XML now.

    Used while the read switch says ``parse``, and for ``NOT_STORED`` parents.
    """

    xml: Any

    @property
    def is_malformed(self) -> bool:
        return ris_xml_is_malformed(self.xml)

    def services(
        self,
        *,
        objekt_id: Any,
        context: Any = None,
        strict_source_validation: bool = False,
    ) -> list[dict[str, Any]]:
        return extract_ris_services_from_xml(
            self.xml,
            objekt_id=objekt_id,
            context=context,
            strict_source_validation=strict_source_validation,
        )

    def row_fields(self, *, objekt_id: Any, context: Any = None) -> dict[str, Any]:
        return extract_ris_row_fields(self.xml, objekt_id=objekt_id, context=context)
