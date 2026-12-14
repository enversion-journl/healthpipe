# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Switches the SFI chain to running without consumers and back (see utils.fhir.sfi_consumers)."""

from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import cast

import dagster as dg
from core.dfm_manager import DfmManager
from core.mssql_application_lock import application_lock
from core.resources import MSSQLResource
from DSA.FHIR.utils.sql_on_fhir.sof_utils import SOF_RESOURCE_CONFIGS, _rebuild_target_indexes
from DSA.SQL.dfm.ifdb_fhir_fuldload import (
    MARKOER_SCHEMA,
    MARKOER_SCOPE,
    MARKOER_TABEL,
    naeste_vindue,
)
from DSO.load.refresh_sfi_datapoint import (
    _REFRESH_LOCK_NAME,
    _STORE_TABLE,
    REBUILD_DONE_SCOPE,
    REBUILD_START_SCOPE,
    reconcile_sfi_datapoint_store,
)
from DSO.load.sync_configs import FHIR_SYNC_CONFIGS
from DSO.load.sync_utils import _nonclustered_index_states
from utils.business_time import DW_TIMEZONE
from utils.fhir.sfi_consumers import (
    CONSUMERS_ABSENT_SCHEMA,
    CONSUMERS_ABSENT_SCOPE,
    CONSUMERS_ABSENT_TABLE,
    FINISH_SCOPE,
    sfi_consumers_absent,
    sfi_store_rebuild_pending,
)

EMPTY_STORE = "empty_store"
REBUILD_INDEXES = "rebuild_consumer_indexes"
SWITCH_OFF = "switch_off"

# Consumer indexes per database and table; DSO's include the ones the store rebuild reads.
STAGING_CONSUMER_INDEXES: dict[str, tuple[str, ...]] = {
    cfg["mssql_table"]: tuple(cfg["consumer_indexes"])
    for cfg in SOF_RESOURCE_CONFIGS.values()
    if cfg.get("consumer_indexes")
}
DSO_CONSUMER_INDEXES: dict[str, tuple[str, ...]] = {
    cfg.table: tuple(cfg.consumer_indexes)
    for cfg in FHIR_SYNC_CONFIGS.values()
    if cfg.consumer_indexes
}


@dg.asset(
    name="sfi_consumers_absent_start",
    group_name="fhir_operations",
    compute_kind="mssql",
    description=(
        "Switch the SFI chain to running without consumers: from the next run the store's "
        "daily refresh is skipped, and the consumer indexes on fhir.QuestionnaireResponse and "
        "fhir.QuestionnaireResponse_item stay disabled instead of being rebuilt after every "
        "window. Run it before a full load while nobody reads SFI data. Idempotent: a second "
        "run keeps the time the switch was first set."
    ),
)
def sfi_consumers_absent_start(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource
) -> dg.MaterializeResult:
    dfm = DfmManager(mssql_target_staging, context)
    since = dfm.get_checkpoint(
        CONSUMERS_ABSENT_SCHEMA, CONSUMERS_ABSENT_TABLE, scope=CONSUMERS_ABSENT_SCOPE
    )
    if since is None:
        since = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
        dfm.set_checkpoint(
            CONSUMERS_ABSENT_SCHEMA,
            CONSUMERS_ABSENT_TABLE,
            value=since,
            mode="full_load",
            scope=CONSUMERS_ABSENT_SCOPE,
        )
        context.log.info(f"The SFI chain runs without consumers from now ({since} UTC).")
    else:
        context.log.info(f"The SFI chain has run without consumers since {since} UTC.")
    return dg.MaterializeResult(metadata={"consumers_absent_since": dg.MetadataValue.text(since)})


sfi_consumers_absent_start_job = dg.define_asset_job(
    name="sfi_consumers_absent_start_job",
    selection=dg.AssetSelection.assets("sfi_consumers_absent_start"),
    description="Switch the SFI chain to running without consumers (one click before a full load).",
)


def empty_sfi_datapoint_store(
    context: dg.AssetExecutionContext, mssql_target_dso: MSSQLResource
) -> int:
    """Truncate the store under the refresh lock; fails if a refresh holds it. Returns rows removed."""
    with (
        application_lock(mssql_target_dso, _REFRESH_LOCK_NAME, timeout_ms=0),
        mssql_target_dso.get_connection() as conn,
    ):
        cursor = conn.cursor()
        try:
            cursor.execute(f"SELECT COUNT_BIG(*) FROM {_STORE_TABLE}")
            removed = int(cursor.fetchone()[0])
            cursor.execute(f"TRUNCATE TABLE {_STORE_TABLE}")
            conn.commit()
        finally:
            cursor.close()
    context.log.info("%s: emptied (%d rows) before the rebuild.", _STORE_TABLE, removed)
    return removed


def release_plan(*, switch_on: bool, store_emptied: bool, history_in: bool) -> list[str]:
    """The steps that end running without consumers at a release, in order; empty when none are."""
    if not switch_on or not history_in:
        return []
    # A store emptied by an earlier run is being rebuilt and must not be emptied again.
    return ([] if store_emptied else [EMPTY_STORE]) + [REBUILD_INDEXES, SWITCH_OFF]


def history_caught_up(marker: str | None, written_on: date | None, today: date) -> bool:
    """Had the full load caught up with its history when its marker was written? It then stays
    caught up: the month a month change opens is already loaded by the daily chain."""
    return naeste_vindue(marker, written_on or today) is None


def _history_in(dfm: DfmManager) -> tuple[bool, str | None]:
    marker = dfm.get_checkpoint(MARKOER_SCHEMA, MARKOER_TABEL, scope=MARKOER_SCOPE)
    written = dfm.checkpoint_updated_at(MARKOER_SCHEMA, MARKOER_TABEL, scope=MARKOER_SCOPE)
    written_on = written.replace(tzinfo=UTC).astimezone(DW_TIMEZONE).date() if written else None
    return history_caught_up(marker, written_on, datetime.now(DW_TIMEZONE).date()), marker


def _clear_row(mssql: MSSQLResource, scope: str, reason: str) -> None:
    with mssql.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(
                "EXEC [meta].[usp_dfm_reset] "
                "@schema_name = ?, @table_name = ?, @new_value = ?, @reason = ?, @scope = ?",
                (CONSUMERS_ABSENT_SCHEMA, CONSUMERS_ABSENT_TABLE, None, reason, scope),
            )
            conn.commit()
        finally:
            cursor.close()


def _clear_rebuild_progress(mssql: MSSQLResource, reason: str) -> None:
    for scope in (REBUILD_DONE_SCOPE, REBUILD_START_SCOPE):
        _clear_row(mssql, scope, reason)


def _rebuild_disabled(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    indexes: dict[str, tuple[str, ...]],
    database: str,
) -> list[str]:
    """Rebuild the named consumer indexes that stand disabled; others are left alone."""
    rebuilt: list[str] = []
    with mssql.get_connection() as conn:
        cursor = conn.cursor()
        try:
            for table, names in indexes.items():
                disabled = [
                    name
                    for name, is_disabled in _nonclustered_index_states(cursor, "fhir", table)
                    if is_disabled and name in names
                ]
                if disabled:
                    context.log.info(
                        f"{database}: rebuilding {len(disabled)} consumer indexes on fhir.{table}."
                    )
                _rebuild_target_indexes(cursor, conn, table, disabled, context)
                rebuilt += [f"{database}:{table}.{name}" for name in disabled]
        finally:
            cursor.close()
    return rebuilt


@dg.asset(
    name="sfi_consumers_absent_end",
    group_name="fhir_operations",
    compute_kind="mssql",
    deps=["staging_infra_dfm", "staging_infra_fhir", "dso_infra_fhir"],
    tags={"layer": "dso", "type": "infrastructure", "domain": "fhir"},
    description=(
        "End running the SFI chain without consumers once the full load's history is in: "
        "empty fhir.SFI_datapoint_store, rebuild the consumer indexes on "
        "fhir.QuestionnaireResponse and fhir.QuestionnaireResponse_item on staging and DSO, "
        "and turn the switch off. The store is then rebuilt in bounded portions, none started around the daily chain "
        "(sfi_consumers_absent_finish). Does nothing while the history is incomplete or the "
        "switch is off; a rerun does not empty a store that is already being rebuilt."
    ),
)
def sfi_consumers_absent_end(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    mssql_target_dso: MSSQLResource,
) -> dg.MaterializeResult:
    dfm = DfmManager(mssql_target_staging, context)
    switch_since = dfm.get_checkpoint(
        CONSUMERS_ABSENT_SCHEMA, CONSUMERS_ABSENT_TABLE, scope=CONSUMERS_ABSENT_SCOPE
    )
    store_emptied = sfi_store_rebuild_pending(dfm)
    history_in, marker = _history_in(dfm)
    steps = release_plan(
        switch_on=switch_since is not None, store_emptied=store_emptied, history_in=history_in
    )
    if not steps:
        state = (
            "the SFI chain is not running without consumers"
            if switch_since is None
            else f"the full load's history is not in yet (marker {marker or 'not set'})"
        )
        context.log.info(f"Nothing to do: {state}.")
        return dg.MaterializeResult(metadata={"steps": dg.MetadataValue.text("-")})

    context.log.info(f"Steps: {', '.join(steps)}.")
    rebuilt: list[str] = []
    removed: list[int] = []

    def empty_store() -> None:
        # Progress from an earlier rebuild must be gone before the rows it describes are.
        _clear_rebuild_progress(mssql_target_staging, "SFI store rebuild starts from empty")
        removed.append(empty_sfi_datapoint_store(context, mssql_target_dso))
        dfm.set_checkpoint(
            CONSUMERS_ABSENT_SCHEMA,
            CONSUMERS_ABSENT_TABLE,
            mode="full_load",
            scope=FINISH_SCOPE,
        )

    def rebuild_indexes() -> None:
        rebuilt.extend(
            _rebuild_disabled(context, mssql_target_dso, DSO_CONSUMER_INDEXES, "DSO")
            + _rebuild_disabled(context, mssql_target_staging, STAGING_CONSUMER_INDEXES, "staging")
        )

    def switch_off() -> None:
        _clear_row(mssql_target_staging, CONSUMERS_ABSENT_SCOPE, "full load history is in")

    actions: dict[str, Callable[[], None]] = {
        EMPTY_STORE: empty_store,
        REBUILD_INDEXES: rebuild_indexes,
        SWITCH_OFF: switch_off,
    }
    for step in steps:
        actions[step]()
        context.log.info(f"{step}: done.")
    return dg.MaterializeResult(
        metadata={
            "steps": dg.MetadataValue.text(", ".join(steps)),
            "target_table": dg.MetadataValue.text(_STORE_TABLE),
            "rows_removed": dg.MetadataValue.int(sum(removed)),
            "rebuilt_indexes": dg.MetadataValue.text(", ".join(rebuilt) or "-"),
            "full_load_marker": dg.MetadataValue.text(marker or "-"),
        }
    )


class StoreRebuildPortionConfig(dg.Config):
    max_resources: int = 10_000_000


@dg.asset(
    name="sfi_consumers_absent_finish",
    group_name="fhir_operations",
    compute_kind="mssql",
    description=(
        "Rebuild the emptied fhir.SFI_datapoint_store one portion at a time: slices of "
        "partitions until about max_resources resources (default 10 million) are in; the run "
        "finishes the slice in progress, and the first slice always runs. The next portion "
        "continues after the last finished slice. When the last slice is in, the store gets "
        "its checkpoint and its daily refresh resumes. Does nothing unless "
        "sfi_consumers_absent_end has emptied the store."
    ),
)
def sfi_consumers_absent_finish(
    context: dg.AssetExecutionContext,
    config: StoreRebuildPortionConfig,
    mssql_target_staging: MSSQLResource,
    mssql_source_staging: MSSQLResource,
    mssql_target_dso: MSSQLResource,
) -> dg.MaterializeResult:
    dfm = DfmManager(mssql_target_staging, context)
    switch_on = sfi_consumers_absent(dfm=dfm)
    if not sfi_store_rebuild_pending(dfm) or switch_on:
        state = (
            "full_infrastructure_setup has not ended running without consumers yet"
            if switch_on
            else "the store is not being rebuilt"
        )
        context.log.info(f"Nothing to do: {state}.")
        return dg.MaterializeResult(metadata={"state": dg.MetadataValue.text(state)})

    result = reconcile_sfi_datapoint_store(
        context,
        mssql_target_dso,
        mssql_source_staging,
        in_slices=True,
        max_resources=config.max_resources,
    )
    metadata = dict(result.metadata or {})
    slices_left = cast(dg.IntMetadataValue, metadata["slices_left"]).value
    if slices_left == 0:
        _clear_row(mssql_target_staging, FINISH_SCOPE, "SFI store rebuilt")
        _clear_rebuild_progress(mssql_target_staging, "SFI store rebuild done")
        context.log.info("The store is rebuilt; its daily refresh resumes.")
    return dg.MaterializeResult(metadata=metadata)


sfi_consumers_absent_finish_job = dg.define_asset_job(
    name="sfi_consumers_absent_finish_job",
    selection=dg.AssetSelection.assets("sfi_consumers_absent_finish"),
    description=(
        "Rebuild one portion of the SFI datapoint store; the sensor starts the next portion "
        "as soon as the previous one ends, starting none around the daily chain, until the store "
        "is rebuilt."
    ),
)
