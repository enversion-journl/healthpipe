# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Factory for the assets that put dw_sk_Borger and populationsansvar on a fct or dm table."""

# NOTE: no ``from __future__ import annotations`` here: Dagster resolves the asset's
# ``config: RunModeConfig`` parameter from its runtime annotation.

import time
from collections.abc import Iterator

import dagster as dg
from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.mssql_application_lock import application_lock
from core.resources import MSSQLResource
from DSA.FHIR.utils.sql_on_fhir.dw_keys import resolve_scope
from DSA.SQL.borger_keys.engine import (
    TABLE_LOCK_TIMEOUT_MS,
    WRITTEN_COLUMNS,
    BorgerKeysConfig,
    run_borger_keys,
)

GROUP_NAME = "dwh_borger_keys"


def create_borger_keys_asset(cfg: BorgerKeysConfig) -> dg.AssetsDefinition:
    """Build the asset that keeps ``dw_sk_Borger`` and ``populationsansvar`` on the table
    up to date.

    DFM checkpoints under the table's schema: ``<table>_BorgerKeys`` holds the highest
    ``dw_timestamp_update`` after the asset's own writes, ``<table>_BorgerKeys_Borger`` the
    read bound on dim.Borger, held back to a dim_Borger run in flight.
    """
    target = f"{cfg.schema}.{cfg.table}"

    @dg.asset(
        name=cfg.asset_name,
        group_name=GROUP_NAME,
        compute_kind="mssql",
        deps=[cfg.writer_asset, "dim_Borger"],
        tags={"layer": "dsa", "kind": "borger_keys"},
        output_required=False,
        description=(
            f"Sets {', '.join(WRITTEN_COLUMNS)} on {target} from dim.Borger at "
            f"{', '.join(cfg.times)} and writes only the rows where one of them changes. "
            f"Skipped, with the table's DSO sync, while the last run of {cfg.writer_asset} "
            "has not succeeded."
        ),
    )
    def _asset(
        context: dg.AssetExecutionContext,
        config: RunModeConfig,
        mssql_target_staging: MSSQLResource,
    ) -> Iterator[dg.MaterializeResult]:
        started = time.monotonic()
        dfm = DfmManager(mssql_target_staging, context)
        run_ctx = dfm.start_dfm_run(
            cfg.schema, cfg.checkpoint_table, dagster_run_id=context.run_id, mode=config.mode
        )
        try:
            with application_lock(
                mssql_target_staging, cfg.lock_name, timeout_ms=TABLE_LOCK_TIMEOUT_MS
            ):
                writer_status = dfm.last_run_status(cfg.schema, cfg.table)
                if writer_status not in (None, "success"):
                    context.log.warning(
                        f"{cfg.asset_name}: the last run of {cfg.writer_asset} is "
                        f"'{writer_status}'; not materialized, so the DSO sync of {target} waits "
                        "for a successful run of the writer."
                    )
                    dfm.complete_dfm_run(run_ctx.log_id, rows_affected=0)
                    return
                # start_dfm_run returns no checkpoint for dm, which is no checkpoint owner.
                checkpoints = {
                    name: dfm.get_checkpoint(cfg.schema, name)
                    for name in (cfg.checkpoint_table, cfg.checkpoint_borger)
                }
                full, reason = resolve_scope(config.mode, checkpoints)
                if reason:
                    context.log.info(f"{cfg.asset_name}: full pass ({reason})")

                # Taken before dim.Borger is read.
                borger_bound = dfm.safe_reader_checkpoint(
                    run_ctx.started_at, writer=("dim", "Borger")
                )

                with mssql_target_staging.get_connection() as conn:
                    cursor = conn.cursor()
                    try:
                        result = run_borger_keys(
                            cursor,
                            conn,
                            cfg,
                            full=full,
                            checkpoints=checkpoints,
                            log=context.log,
                        )
                    finally:
                        cursor.close()

                if config.should_advance_checkpoint:
                    if result["table_watermark"]:
                        dfm.set_checkpoint(
                            cfg.schema,
                            cfg.checkpoint_table,
                            value=result["table_watermark"],
                            mode=config.mode,
                        )
                    if borger_bound:
                        dfm.set_checkpoint(
                            cfg.schema, cfg.checkpoint_borger, value=borger_bound, mode=config.mode
                        )

            dfm.complete_dfm_run(
                run_ctx.log_id,
                checkpoint_after=(
                    result["table_watermark"] if config.should_advance_checkpoint else None
                ),
                rows_affected=result["rows_written"],
            )
        except Exception as exc:
            dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
            raise

        yield dg.MaterializeResult(
            metadata={
                "mode": config.mode,
                "full_pass": full,
                "primary_key": result["primary_key"],
                "candidates": result["candidates"],
                "row_count": result["rows_written"],
                "batches": result["batches"],
                "checkpoints_used": dg.MetadataValue.json(checkpoints),
                "distribution": dg.MetadataValue.json(result["distribution"] or {}),
                "seconds": round(time.monotonic() - started, 1),
                "source_table": "dim.Borger",
                "target_table": target,
            }
        )

    return _asset


__all__ = ["GROUP_NAME", "create_borger_keys_asset"]
