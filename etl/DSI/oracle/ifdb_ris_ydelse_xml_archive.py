# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unpack the RIS_YDELSE XML from arc into relational archive tables.

``arc_ris_ydelse_xml_ifdb`` reads ``arc.ifdb_ris_ydelse``, runs the RIS XML
parser on each parent's XML and replaces the parent's rows in
``arc.ifdb_ris_ydelse_xml`` (header), ``arc.ifdb_ris_ydelse_xml_service`` and
``arc.ifdb_ris_ydelse_xml_service_tillaegskode``. See
``DSI/oracle/ifdb_xml/ris_ydelse_codec.py`` for what is stored and
``DSI/oracle/ifdb_xml/unpack_runner.py`` for the checkpoint and run modes
(DFMState ``dfm.ifdb_ris_ydelse_xml``, a watermark on the parent's
``dw_timestamp_update``).

Every parent is unpacked, soft-deleted ones included (the FHIR builders read them).

``arc_ris_ydelse_xml_history_ifdb`` unpacks the parents before the delta
unpack's first checkpoint, in bounded runs (``run_history_unpack``), through the
same batch writer. It is in its own group, so no daily job runs it.
"""

import multiprocessing as _mp
import threading
from dataclasses import dataclass, field
from typing import Any

import dagster as dg
from core.dfm_config import RunModeConfig
from core.parallel import (
    ParallelStage,
    configure_spawn_import_paths_for_file,
    env_int,
)
from core.resources import MSSQLResource
from DSI.oracle.ifdb_xml.read_switch import DFM_SCHEMA, RIS_YDELSE
from DSI.oracle.ifdb_xml.ris_ydelse_codec import (
    HEADER_COLUMNS,
    HEADER_INT_COLUMNS,
    HEADER_TABLE,
    OUTCOME_MALFORMED,
    OUTCOME_NO_XML,
    OUTCOME_PARSED,
    SERVICE_COLUMNS,
    SERVICE_INT_COLUMNS,
    SERVICE_TABLE,
    TILLAEGSKODE_COLUMNS,
    TILLAEGSKODE_INT_COLUMNS,
    TILLAEGSKODE_TABLE,
    RisUnpackResult,
    encode,
    not_stored_header,
    unpack_task,
)
from DSI.oracle.ifdb_xml.unpack_runner import (
    HISTORY_GROUP,
    HistoryUnpackConfig,
    ParsePool,
    TableRows,
    WatermarkUnpack,
    header_rows,
    replace_parent_rows,
    run_chain_unpack,
    run_family_history,
    run_family_unpack,
    stage_parse_pool,
)

_PARENT_TABLE = "arc.ifdb_ris_ydelse"
_PARENT_WRITER = ("arc", "ifdb_ris_ydelse")
DFM_CHECKPOINT = (DFM_SCHEMA, RIS_YDELSE)

_SELECT_PARENTS = "SELECT [OBJEKT_ID], [XML], [dw_timestamp_update], [dw_is_deleted]"

# Parents per delta slice: the granularity at which the checkpoint advances.
_SLICE_MAX_ROWS = env_int("IFDB_RIS_XML_UNPACK_SLICE_MAX_ROWS", 1_000_000, minimum=1)
# Parents per fetch/parse/write batch: bounds memory and the size of one transaction.
_BATCH_SIZE = env_int("IFDB_RIS_XML_UNPACK_BATCH_SIZE", 10_000, minimum=1)

_UNPACK_STAGE = ParallelStage.from_env(
    stage_id="ifdb.arc.ris_ydelse_xml.unpack",
    env_prefix="IFDB_RIS_XML_UNPACK",
    default_max_workers=2,
    default_parallel_threshold=5_000,
    default_chunksize=200,
    default_max_logged_errors=10,
    mp_context=_mp.get_context("spawn"),
    before_parallel_start=configure_spawn_import_paths_for_file(__file__),
)


_STATS_LOCK = threading.Lock()


@dataclass
class _Stats:
    services: int = 0
    tillaegskoder: int = 0
    outcomes: dict[str, int] = field(
        default_factory=lambda: dict.fromkeys(
            (OUTCOME_PARSED, OUTCOME_NO_XML, OUTCOME_MALFORMED), 0
        )
    )
    logged_errors: int = 0
    not_stored: int = 0


def _unpack_batch(
    parents: list[dict[str, Any]], stats: _Stats, pool: ParsePool
) -> list[RisUnpackResult]:
    """Parse one batch of parent rows (in the run's process pool above its threshold)."""
    logger = dg.get_dagster_logger()
    results: list[RisUnpackResult | None] = [None] * len(parents)
    tasks = [(idx, p["OBJEKT_ID"], p["XML"]) for idx, p in enumerate(parents)]

    def _consume(results_iter: Any) -> None:
        for idx, result in results_iter:
            results[idx] = result
            if result.parse_error and stats.logged_errors < _UNPACK_STAGE.max_logged_errors:
                logger.warning(result.parse_error)
                stats.logged_errors += 1

    _consume(pool.map(tasks))
    missing = [parents[i]["OBJEKT_ID"] for i, r in enumerate(results) if r is None]
    if missing:
        raise RuntimeError(f"Unpack returned no result for {len(missing)} parents: {missing[:5]}")
    return results  # type: ignore[return-value]


def _write_batch(
    conn: Any, parents: list[dict[str, Any]], results: list[RisUnpackResult], stats: _Stats
) -> None:
    """Replace the batch's rows in all three tables in one transaction, then commit."""
    headers: list[dict[str, Any]] = []
    services: list[dict[str, Any]] = []
    tillaeg: list[dict[str, Any]] = []
    not_stored = 0
    for parent, result in zip(parents, results, strict=True):
        try:
            header, service_rows, kode_rows = encode(result)
        except (ValueError, TypeError, OverflowError) as exc:
            # A value the columns cannot hold: the marker makes the reader parse this parent.
            dg.get_dagster_logger().warning(f"Not stored, OBJEKT_ID {parent['OBJEKT_ID']}: {exc}")
            not_stored += 1
            header, service_rows, kode_rows = not_stored_header(parent["OBJEKT_ID"]), [], []
        header["SRC_DW_TIMESTAMP_UPDATE"] = parent["dw_timestamp_update"]
        header["dw_is_deleted"] = int(bool(parent["dw_is_deleted"]))
        headers.append(header)
        services.extend(service_rows)
        tillaeg.extend(kode_rows)

    replace_parent_rows(
        conn,
        [p["OBJEKT_ID"] for p in parents],
        # Header first: a replace then waits for a history insert of the same parent
        # to commit before it deletes that parent's child rows.
        (HEADER_TABLE, SERVICE_TABLE, TILLAEGSKODE_TABLE),
        (
            header_rows(HEADER_TABLE, HEADER_COLUMNS, HEADER_INT_COLUMNS, headers),
            TableRows(SERVICE_TABLE, SERVICE_COLUMNS, services, SERVICE_INT_COLUMNS),
            TableRows(TILLAEGSKODE_TABLE, TILLAEGSKODE_COLUMNS, tillaeg, TILLAEGSKODE_INT_COLUMNS),
        ),
    )
    # Counted once written: writer threads share the stats, and a batch can be retried.
    with _STATS_LOCK:
        stats.not_stored += not_stored
        for result in results:
            stats.outcomes[result.outcome] += 1
        stats.services += len(services)
        stats.tillaegskoder += len(tillaeg)


def _spec(stats: _Stats, pool: ParsePool) -> WatermarkUnpack:
    """The unpack spec shared by the delta and the history asset."""

    return WatermarkUnpack(
        parent_table=_PARENT_TABLE,
        parent_writer=_PARENT_WRITER,
        dfm_schema=DFM_CHECKPOINT[0],
        dfm_table=DFM_CHECKPOINT[1],
        select_parents=_SELECT_PARENTS,
        parse_batch=lambda parents: _unpack_batch(parents, stats, pool),
        write_batch=lambda conn, parents, results: _write_batch(conn, parents, results, stats),
        slice_max_rows=_SLICE_MAX_ROWS,
        batch_size=_BATCH_SIZE,
        seed_from=(("fhir_server", "Procedure_RisYdelse"), ("fhir_server", "ServiceRequest")),
        header_table=HEADER_TABLE,
        parent_ts_index="IX_arc_ris_ydelse_ifdb_DW_Timestamp_Update",
    )


def _parse_pool(workers: int) -> ParsePool:
    return stage_parse_pool(unpack_task, _UNPACK_STAGE, workers)


def _summarizer(context: dg.AssetExecutionContext, stats: _Stats):
    def _summarize() -> None:
        if stats.outcomes[OUTCOME_MALFORMED]:
            context.log.warning(f"RIS XML not well-formed: {stats.outcomes[OUTCOME_MALFORMED]}")
        context.log.info(
            f"Unpacked {stats.services} services and {stats.tillaegskoder} tillaegskoder "
            f"(outcomes {stats.outcomes})"
        )

    return _summarize


def _stats_metadata(stats: _Stats) -> dict[str, Any]:
    return {
        "not_stored_count": dg.MetadataValue.int(stats.not_stored),
        "service_row_count": dg.MetadataValue.int(stats.services),
        "tillaegskode_row_count": dg.MetadataValue.int(stats.tillaegskoder),
        "parsed_count": dg.MetadataValue.int(stats.outcomes[OUTCOME_PARSED]),
        "no_xml_count": dg.MetadataValue.int(stats.outcomes[OUTCOME_NO_XML]),
        "malformed_count": dg.MetadataValue.int(stats.outcomes[OUTCOME_MALFORMED]),
        "source_table": dg.MetadataValue.text(_PARENT_TABLE),
        "target_table": dg.MetadataValue.text(
            f"{HEADER_TABLE}, {SERVICE_TABLE}, {TILLAEGSKODE_TABLE}"
        ),
    }


def run_unpack(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    config: RunModeConfig,
    max_parents: int | None = None,
) -> dg.MaterializeResult:
    """Unpack the RIS XML of the parents the run mode selects."""
    stats = _Stats()
    return run_family_unpack(
        context,
        mssql,
        config,
        _parse_pool(_UNPACK_STAGE.policy.max_workers),
        lambda pool: _spec(stats, pool),
        _summarizer(context, stats),
        lambda: _stats_metadata(stats),
        max_parents,
    )


def run_history(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    max_parents: int,
    skip_unpacked: bool = True,
    parse_workers: int = 0,
    writers: int = 1,
) -> dg.MaterializeResult:
    """Unpack the next part of the history; see ``run_history_unpack``."""
    stats = _Stats()
    return run_family_history(
        context,
        mssql,
        _parse_pool,
        lambda pool: _spec(stats, pool),
        _summarizer(context, stats),
        lambda: _stats_metadata(stats),
        max_parents,
        skip_unpacked,
        parse_workers,
        writers,
    )


@dg.asset(
    name="arc_ris_ydelse_xml_ifdb",
    group_name="ifdb_archive",
    compute_kind="python",
    deps=[dg.AssetKey(["arc_ris_ydelse_ifdb"])],
    tags={
        "domain": "ifdb",
        "layer": "archive",
        "source": "ifdb",
        "entity": "ris_ydelse",
    },
    description=(
        "Unpack arc.ifdb_ris_ydelse.XML into arc.ifdb_ris_ydelse_xml (one row per "
        "parent), arc.ifdb_ris_ydelse_xml_service (one row per service group) and "
        "arc.ifdb_ris_ydelse_xml_service_tillaegskode; checkpoint = watermark on the "
        "parent's dw_timestamp_update."
    ),
)
def arc_ris_ydelse_xml_ifdb(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> dg.MaterializeResult:
    """Unpack the RIS-ydelse XML of changed parents into the archive."""
    return run_chain_unpack(
        context,
        mssql_target_staging,
        config,
        RIS_YDELSE,
        lambda effective, budget: run_unpack(context, mssql_target_staging, effective, budget),
    )


@dg.asset(
    name="arc_ris_ydelse_xml_history_ifdb",
    group_name=HISTORY_GROUP,
    compute_kind="python",
    deps=[dg.AssetKey(["arc_ris_ydelse_xml_ifdb"])],
    tags={
        "domain": "ifdb",
        "layer": "archive",
        "source": "ifdb",
        "entity": "ris_ydelse",
    },
    description=(
        "Unpack the RIS-ydelse XML of the parents before the delta unpack's first "
        "checkpoint into the same tables, oldest first and about max_parents per "
        "run (it finishes the slice in progress); checkpoint = watermark on the "
        "parent's dw_timestamp_update, up to the history end the first delta run "
        "recorded."
    ),
)
def arc_ris_ydelse_xml_history_ifdb(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: HistoryUnpackConfig,
) -> dg.MaterializeResult:
    """Unpack the next part of the RIS-ydelse XML history."""
    return run_history(
        context,
        mssql_target_staging,
        config.max_parents,
        config.skip_unpacked,
        config.parse_workers,
        config.writers,
    )


ifdb_ris_ydelse_xml_archive_assets = [arc_ris_ydelse_xml_ifdb, arc_ris_ydelse_xml_history_ifdb]
