# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""XML parse workers for AKTIVITETSRESULTAT."""

from datetime import datetime
from typing import Any

from core.parallel import run_parallel_stage
from DSA.FHIR.utils.ifdb.aktivitetsresultat_config import (
    _XML_FAST_PARSE_STAGE,
    _XML_LOSSLESS_PARSE_STAGE,
)
from DSA.FHIR.utils.ifdb.aktivitetsresultat_identifiers import _build_aktivitets_id
from DSA.FHIR.utils.ifdb.ward_unit_bed import parse_archive_datetime
from DSA.FHIR.utils.ifdb.xml_archive_guard import (
    raise_not_ready,
    require_current_headers,
    sample_ids,
)
from DSI.oracle.ifdb_xml import aktivitetsresultat_codec
from DSI.oracle.ifdb_xml.aktivitetsresultat_parser import (
    AktivitetskontekstRow,
    AktivitetsresultatRow,
    parse_aktivitetsresultat_xml,
    parse_xml_components_fast,
)

_LosslessParseResult = tuple[
    int,
    list[AktivitetsresultatRow],
    AktivitetskontekstRow | None,
    int,
    str | None,
]

_XmlParseTask = tuple[int, int, str]

_LosslessParseTask = tuple[int, int, str, datetime | None]

_XmlComponentData = tuple[str | None, str | None]

_XmlParseResult = tuple[int, list[_XmlComponentData], int, str | None]


def _parse_xml_lossless_worker(task: _LosslessParseTask) -> _LosslessParseResult:
    """Worker for lossless XML parse -- returns full AktivitetsresultatRow list + KontekstRow."""
    row_idx, aktivitets_id, xml_payload, opdateret_tid = task
    error_message: str | None = None
    try:
        rows, kontekst = parse_aktivitetsresultat_xml(
            xml_string=xml_payload, aktivitets_id=aktivitets_id, opdateret_tid=opdateret_tid
        )
        xml_errors = 1 if (rows and rows[0].xml_status == -1) else 0
    except Exception as exc:
        rows = []
        kontekst = None
        xml_errors = 1
        error_message = f"XML parse error for aktivitets_id={aktivitets_id}: {exc}"
    return row_idx, rows, kontekst, xml_errors, error_message


def _parse_xml_lossless_for_rows(
    rows: list[dict[str, Any]],
    logger: Any,
) -> tuple[
    list[list[AktivitetsresultatRow] | None],
    list[AktivitetskontekstRow | None],
    int,
]:
    """Parse XML payloads for all rows using the lossless full parser.

    Returns:
        (parsed_rows_by_index, kontekst_by_index, total_xml_errors)
    """
    n = len(rows)
    parsed_by_index: list[list[AktivitetsresultatRow] | None] = [None] * n
    kontekst_by_index: list[AktivitetskontekstRow | None] = [None] * n
    tasks: list[_LosslessParseTask] = []
    for idx, row_dict in enumerate(rows):
        xml_data = row_dict.get("XML")
        if not xml_data:
            continue
        tasks.append(
            (
                idx,
                _build_aktivitets_id(row_dict.get("OBJEKT_ID")),
                str(xml_data),
                parse_archive_datetime(row_dict.get("OPDATERET_TID")),
            )
        )

    if not tasks:
        return parsed_by_index, kontekst_by_index, 0

    xml_errors = 0
    logged_errors = 0

    def _consume(results_iter: Any) -> None:
        nonlocal xml_errors, logged_errors
        for row_idx, xml_rows, kontekst, err_count, error_message in results_iter:
            parsed_by_index[row_idx] = xml_rows
            kontekst_by_index[row_idx] = kontekst
            xml_errors += err_count
            if error_message and logged_errors < _XML_LOSSLESS_PARSE_STAGE.max_logged_errors:
                logger.warning(error_message)
                logged_errors += 1

    run_parallel_stage(
        _XML_LOSSLESS_PARSE_STAGE,
        tasks=tasks,
        worker_fn=_parse_xml_lossless_worker,
        logger=logger,
        consume_results=_consume,
    )

    if xml_errors:
        logger.warning("Total XML parse errors: %d", xml_errors)

    return parsed_by_index, kontekst_by_index, xml_errors


XML_UNPACK_ASSET = "arc_aktivitetsresultat_xml_ifdb"
_ENTITY = "aktivitetsresultat"


def load_parsed_rows_and_derivations_from_archive(
    rows: list[dict[str, Any]],
    mssql_target_staging: Any,
    logger: Any,
) -> tuple[
    list[list[AktivitetsresultatRow] | None],
    list[AktivitetskontekstRow | None],
    list[aktivitetsresultat_codec.RowDerivations | None],
    int,
]:
    """The unpacked XML of ``rows`` from the archive, by row index.

    Returns ``(parsed_rows, kontekst, derivations, xml_errors)``: the first, second
    and last are what ``_parse_xml_lossless_for_rows`` returns for the same rows;
    ``derivations`` holds each row's stored ``RowDerivations``, or ``None`` for a row
    without parsed rows or without stored derived values. A missing or stale header,
    or one built with another ``MODELLERINGSNAVN``, raises ``XmlArchiveNotReadyError``;
    a ``NOT_STORED`` parent is parsed here.
    """
    n = len(rows)
    parsed_by_index: list[list[AktivitetsresultatRow] | None] = [None] * n
    kontekst_by_index: list[AktivitetskontekstRow | None] = [None] * n
    derived_by_index: list[aktivitetsresultat_codec.RowDerivations | None] = [None] * n
    if not rows:
        return parsed_by_index, kontekst_by_index, derived_by_index, 0

    objekt_ids = [row_dict.get("OBJEKT_ID") for row_dict in rows]
    with mssql_target_staging.get_connection() as conn:
        unpacked = aktivitetsresultat_codec.load_unpacked(conn, objekt_ids)

    require_current_headers(
        rows, unpacked, _ENTITY, aktivitetsresultat_codec.HEADER_TABLE, XML_UNPACK_ASSET
    )

    not_stored = [
        idx
        for idx, objekt_id in enumerate(objekt_ids)
        if unpacked[objekt_id][0].get("PARSE_OUTCOME")
        == aktivitetsresultat_codec.OUTCOME_NOT_STORED
    ]
    skip = set(not_stored)

    xml_errors = 0
    logged_errors = 0
    underived: list[Any] = []
    other_model: list[Any] = []
    max_logged_errors = _XML_LOSSLESS_PARSE_STAGE.max_logged_errors
    for idx, objekt_id in enumerate(objekt_ids):
        if idx in skip:
            continue
        header, elements = unpacked[objekt_id]
        xml_rows, kontekst = aktivitetsresultat_codec.decode(
            header, elements, parse_archive_datetime(rows[idx].get("OPDATERET_TID"))
        )
        parsed_by_index[idx] = xml_rows
        kontekst_by_index[idx] = kontekst
        document = aktivitetsresultat_codec.decode_derivations(header, elements)
        if document is None:
            underived.append(objekt_id)
        elif document.model_name != rows[idx].get("MODELLERINGSNAVN"):
            other_model.append(objekt_id)
        elif xml_rows:
            derived_by_index[idx] = aktivitetsresultat_codec.RowDerivations(xml_rows, document)
        if header.get("PARSE_OUTCOME") == aktivitetsresultat_codec.OUTCOME_ERROR:
            xml_errors += 1
            if logged_errors < max_logged_errors:
                # PARSE_ERROR holds the worker's own message, logged as-is.
                logger.warning(
                    header.get("PARSE_ERROR")
                    or f"XML parse error for aktivitets_id={_build_aktivitets_id(objekt_id)}"
                )
                logged_errors += 1
        elif xml_rows and xml_rows[0].xml_status == -1:
            xml_errors += 1

    if other_model:
        raise_not_ready(
            _ENTITY,
            aktivitetsresultat_codec.HEADER_TABLE,
            XML_UNPACK_ASSET,
            "an unpacked XML header built with another MODELLERINGSNAVN",
            other_model,
        )
    if underived:
        logger.warning(
            "%d row(s) were unpacked without derived values (derivation error); "
            "they are computed while building (OBJEKT_ID %s)",
            len(underived),
            sample_ids(underived),
        )

    if xml_errors:
        logger.warning("Total XML parse errors: %d", xml_errors)

    if not_stored:
        inline_parsed, inline_kontekst, inline_errors = _parse_xml_lossless_for_rows(
            [rows[idx] for idx in not_stored], logger
        )
        for position, idx in enumerate(not_stored):
            parsed_by_index[idx] = inline_parsed[position]
            kontekst_by_index[idx] = inline_kontekst[position]
        xml_errors += inline_errors

    return parsed_by_index, kontekst_by_index, derived_by_index, xml_errors


def _parse_xml_components_worker(task: _XmlParseTask) -> _XmlParseResult:
    """Worker for fast (Navn,Vaerdi)-only parse -- opt-in via IFDB_XML_FAST_MODE=1."""
    row_idx, aktivitets_id, xml_payload = task
    error_message: str | None = None
    try:
        components, xml_errors = parse_xml_components_fast(xml_payload)
    except Exception as exc:
        components = []
        xml_errors = 1
        error_message = f"XML parse error for aktivitets_id={aktivitets_id}: {exc}"
    return row_idx, components, xml_errors, error_message


def _parse_xml_components_for_rows(
    rows: list[dict[str, Any]],
    logger: Any,
) -> tuple[list[list[_XmlComponentData] | None], int]:
    """Parse XML payloads using the fast component-only parser (opt-in mode)."""
    parsed_by_index: list[list[_XmlComponentData] | None] = [None] * len(rows)
    tasks: list[_XmlParseTask] = []
    for idx, row_dict in enumerate(rows):
        xml_data = row_dict.get("XML")
        if not xml_data:
            continue
        tasks.append((idx, _build_aktivitets_id(row_dict.get("OBJEKT_ID")), str(xml_data)))

    if not tasks:
        return parsed_by_index, 0

    xml_errors = 0
    logged_errors = 0

    def _consume(results_iter: Any) -> None:
        nonlocal xml_errors, logged_errors
        for row_idx, components, err_count, error_message in results_iter:
            parsed_by_index[row_idx] = components
            xml_errors += err_count
            if error_message and logged_errors < _XML_FAST_PARSE_STAGE.max_logged_errors:
                logger.warning(error_message)
                logged_errors += 1

    run_parallel_stage(
        _XML_FAST_PARSE_STAGE,
        tasks=tasks,
        worker_fn=_parse_xml_components_worker,
        logger=logger,
        consume_results=_consume,
    )

    if xml_errors:
        logger.warning("Total XML parse errors: %d", xml_errors)

    return parsed_by_index, xml_errors
