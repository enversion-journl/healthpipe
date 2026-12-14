# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unpack the AKTIVITETSRESULTAT XML from arc into relational archive tables.

``arc_aktivitetsresultat_xml_ifdb`` reads ``arc.ifdb_aktivitetsresultat``, parses
each parent's XML with the same parser and the same per-row semantics as the
FHIR builder, and replaces the parent's rows in
``arc.ifdb_aktivitetsresultat_xml`` (header) and
``arc.ifdb_aktivitetsresultat_xml_element`` (one row per parsed row). See
``DSI/oracle/ifdb_xml/aktivitetsresultat_codec.py`` for the stored layout.

Checkpoint (DFMState ``dfm.ifdb_aktivitetsresultat_xml``): a watermark on the
PARENT's ``dw_timestamp_update``. While the read switch (``read_switch``) says
``archive``, the FHIR builders cap their window at it.
See ``DSI/oracle/ifdb_xml/unpack_runner.py`` for the run modes and slicing.

Each parent's pure derivations (SFI code, datatype, flags, …) are computed in
the same worker and stored beside the parsed rows; the parent's
``MODELLERINGSNAVN`` is read for the SFI codes. A parent whose derivation
raises is still unpacked, with the error stored instead of the values.

Per batch of parents, one transaction deletes their old header and element
rows and inserts the new ones. Each batch is committed in its own transaction;
the next batch is parsed meanwhile (see ``unpack_runner``).
Every parent is unpacked, soft-deleted ones included (the FHIR builder reads them).

``arc_aktivitetsresultat_xml_history_ifdb`` unpacks the parents before the delta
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
from DSI.oracle.ifdb_xml.aktivitetsresultat_codec import (
    ELEMENT_COLUMNS,
    ELEMENT_INT_COLUMNS,
    ELEMENT_TABLE,
    HEADER_COLUMNS,
    HEADER_INT_COLUMNS,
    HEADER_TABLE,
    OUTCOME_ERROR,
    OUTCOME_NO_XML,
    OUTCOME_PARSED,
    UnpackResult,
    encode,
    not_stored_header,
    unpack_task,
)
from DSI.oracle.ifdb_xml.read_switch import AKTIVITETSRESULTAT, DFM_SCHEMA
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

_PARENT_TABLE = "arc.ifdb_aktivitetsresultat"
_PARENT_WRITER = ("arc", "ifdb_aktivitetsresultat")
_DFM_SCHEMA = DFM_SCHEMA
_DFM_TABLE = "ifdb_aktivitetsresultat_xml"

_SELECT_PARENTS = (
    "SELECT [OBJEKT_ID], [XML], [MODELLERINGSNAVN], [dw_timestamp_update], [dw_is_deleted]"
)

# Parents per delta slice: the granularity at which the checkpoint advances.
_SLICE_MAX_ROWS = env_int("IFDB_XML_UNPACK_SLICE_MAX_ROWS", 1_000_000, minimum=1)
# Parents per fetch/parse/write batch: bounds memory and the size of one transaction.
_BATCH_SIZE = env_int("IFDB_XML_UNPACK_BATCH_SIZE", 10_000, minimum=1)

_UNPACK_STAGE = ParallelStage.from_env(
    stage_id="ifdb.arc.aktivitetsresultat_xml.unpack",
    env_prefix="IFDB_XML_UNPACK",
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
    elements: int = 0
    outcomes: dict[str, int] = field(
        default_factory=lambda: dict.fromkeys((OUTCOME_PARSED, OUTCOME_NO_XML, OUTCOME_ERROR), 0)
    )
    xml_errors: int = 0
    derivation_errors: int = 0
    logged_errors: int = 0
    not_stored: int = 0


def _unpack_batch(
    parents: list[dict[str, Any]], stats: _Stats, pool: ParsePool
) -> list[UnpackResult]:
    """Parse one batch of parent rows (in the run's process pool above its threshold)."""
    logger = dg.get_dagster_logger()
    results: list[UnpackResult | None] = [None] * len(parents)
    tasks = [
        (idx, p["OBJEKT_ID"], p["XML"], p["MODELLERINGSNAVN"]) for idx, p in enumerate(parents)
    ]

    def _consume(results_iter: Any) -> None:
        for idx, result in results_iter:
            results[idx] = result
            for message in (result.parse_error, result.derivation_error):
                if message and stats.logged_errors < _UNPACK_STAGE.max_logged_errors:
                    logger.warning(message)
                    stats.logged_errors += 1

    _consume(pool.map(tasks))
    missing = [parents[i]["OBJEKT_ID"] for i, r in enumerate(results) if r is None]
    if missing:
        raise RuntimeError(f"Unpack returned no result for {len(missing)} parents: {missing[:5]}")
    return results  # type: ignore[return-value]


def _write_batch(
    conn: Any, parents: list[dict[str, Any]], results: list[UnpackResult], stats: _Stats
) -> None:
    """Replace the batch's header and element rows in one transaction, then commit."""
    headers: list[dict[str, Any]] = []
    elements: list[dict[str, Any]] = []
    not_stored = 0
    for parent, result in zip(parents, results, strict=True):
        try:
            header, rows = encode(result)
        except (ValueError, TypeError, OverflowError) as exc:
            # A value the columns cannot hold: the marker makes the reader parse this parent.
            dg.get_dagster_logger().warning(f"Not stored, OBJEKT_ID {parent['OBJEKT_ID']}: {exc}")
            not_stored += 1
            header, rows = not_stored_header(parent["OBJEKT_ID"]), []
        header["SRC_DW_TIMESTAMP_UPDATE"] = parent["dw_timestamp_update"]
        header["dw_is_deleted"] = int(bool(parent["dw_is_deleted"]))
        headers.append(header)
        elements.extend(rows)

    replace_parent_rows(
        conn,
        [p["OBJEKT_ID"] for p in parents],
        # Header first: a replace then waits for a history insert of the same parent
        # to commit before it deletes that parent's element rows.
        (HEADER_TABLE, ELEMENT_TABLE),
        (
            header_rows(HEADER_TABLE, HEADER_COLUMNS, HEADER_INT_COLUMNS, headers),
            TableRows(ELEMENT_TABLE, ELEMENT_COLUMNS, elements, ELEMENT_INT_COLUMNS),
        ),
    )
    # Counted once written: writer threads share the stats, and a batch can be retried.
    with _STATS_LOCK:
        stats.not_stored += not_stored
        stats.elements += len(elements)
        for result in results:
            stats.outcomes[result.outcome] += 1
            if result.outcome == OUTCOME_ERROR or (result.rows and result.rows[0].xml_status == -1):
                stats.xml_errors += 1
            if result.derivation_error:
                stats.derivation_errors += 1


def _spec(stats: _Stats, pool: ParsePool) -> WatermarkUnpack:
    """The unpack spec shared by the delta and the history asset."""

    return WatermarkUnpack(
        parent_table=_PARENT_TABLE,
        parent_writer=_PARENT_WRITER,
        dfm_schema=_DFM_SCHEMA,
        dfm_table=_DFM_TABLE,
        select_parents=_SELECT_PARENTS,
        parse_batch=lambda parents: _unpack_batch(parents, stats, pool),
        write_batch=lambda conn, parents, results: _write_batch(conn, parents, results, stats),
        slice_max_rows=_SLICE_MAX_ROWS,
        batch_size=_BATCH_SIZE,
        seed_from=(("fhir_server", "Aktivitetsresultat_SFI"),),
        header_table=HEADER_TABLE,
        parent_ts_index="IX_arc_aktivitetsresultat_ifdb_DW_Timestamp_Update",
    )


def _parse_pool(workers: int) -> ParsePool:
    return stage_parse_pool(unpack_task, _UNPACK_STAGE, workers)


def _summarizer(context: dg.AssetExecutionContext, stats: _Stats):
    def _summarize() -> None:
        if stats.xml_errors:
            context.log.warning(f"Total XML parse errors: {stats.xml_errors}")
        if stats.derivation_errors:
            context.log.warning(
                f"Parents stored without derived values: {stats.derivation_errors} "
                "(the FHIR builders compute them for these)"
            )
        context.log.info(f"Unpacked {stats.elements} element rows (outcomes {stats.outcomes})")

    return _summarize


def _stats_metadata(stats: _Stats) -> dict[str, Any]:
    return {
        "not_stored_count": dg.MetadataValue.int(stats.not_stored),
        "element_row_count": dg.MetadataValue.int(stats.elements),
        "parsed_count": dg.MetadataValue.int(stats.outcomes[OUTCOME_PARSED]),
        "no_xml_count": dg.MetadataValue.int(stats.outcomes[OUTCOME_NO_XML]),
        "parse_error_count": dg.MetadataValue.int(stats.outcomes[OUTCOME_ERROR]),
        "xml_error_count": dg.MetadataValue.int(stats.xml_errors),
        "derivation_error_count": dg.MetadataValue.int(stats.derivation_errors),
        "source_table": dg.MetadataValue.text(_PARENT_TABLE),
        "target_table": dg.MetadataValue.text(f"{HEADER_TABLE}, {ELEMENT_TABLE}"),
    }


def run_unpack(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    config: RunModeConfig,
    max_parents: int | None = None,
) -> dg.MaterializeResult:
    """Unpack the parents the run mode selects; see the module docstring."""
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
    name="arc_aktivitetsresultat_xml_ifdb",
    group_name="ifdb_archive",
    compute_kind="python",
    deps=[dg.AssetKey(["arc_aktivitetsresultat_ifdb"])],
    tags={
        "domain": "ifdb",
        "layer": "archive",
        "source": "ifdb",
        "entity": "aktivitetsresultat",
    },
    description=(
        "Unpack arc.ifdb_aktivitetsresultat.XML into arc.ifdb_aktivitetsresultat_xml "
        "(one row per parent) and arc.ifdb_aktivitetsresultat_xml_element (one row per "
        "parsed row); checkpoint = watermark on the parent's dw_timestamp_update."
    ),
)
def arc_aktivitetsresultat_xml_ifdb(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> dg.MaterializeResult:
    """Unpack the aktivitetsresultat XML of changed parents into the archive."""
    return run_chain_unpack(
        context,
        mssql_target_staging,
        config,
        AKTIVITETSRESULTAT,
        lambda effective, budget: run_unpack(context, mssql_target_staging, effective, budget),
    )


@dg.asset(
    name="arc_aktivitetsresultat_xml_history_ifdb",
    group_name=HISTORY_GROUP,
    compute_kind="python",
    deps=[dg.AssetKey(["arc_aktivitetsresultat_xml_ifdb"])],
    tags={
        "domain": "ifdb",
        "layer": "archive",
        "source": "ifdb",
        "entity": "aktivitetsresultat",
    },
    description=(
        "Unpack the aktivitetsresultat XML of the parents before the delta unpack's "
        "first checkpoint into the same tables, oldest first and about max_parents "
        "per run (it finishes the slice in progress); checkpoint = watermark on the "
        "parent's dw_timestamp_update, up to the history end the first delta run "
        "recorded."
    ),
)
def arc_aktivitetsresultat_xml_history_ifdb(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: HistoryUnpackConfig,
) -> dg.MaterializeResult:
    """Unpack the next part of the aktivitetsresultat XML history."""
    return run_history(
        context,
        mssql_target_staging,
        config.max_parents,
        config.skip_unpacked,
        config.parse_workers,
        config.writers,
    )


ifdb_xml_archive_assets = [arc_aktivitetsresultat_xml_ifdb, arc_aktivitetsresultat_xml_history_ifdb]
