# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Map Update: Personale

Assign dw_ek_Personale to staff persons via IDENTITY.
Reads the CleanCodes from stg.dim_Personale and INSERTs the ones map.Personale
does not hold yet (insert-only; a person key keeps its dw_ek_Personale for good).
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

INSERT_SQL = f"""
    INSERT INTO [map].[Personale] (
        clean_code_Personale,
        dw_timestamp_insert,
        dw_timestamp_update
    )
    SELECT
        source.clean_code_Personale,
        {WRITE_TIMESTAMP_UTC},
        {WRITE_TIMESTAMP_UTC}
    FROM [stg].[dim_Personale] source
    WHERE source.clean_code_Personale IS NOT NULL
      AND NOT EXISTS (
          SELECT 1
          FROM [map].[Personale] m
          WHERE m.clean_code_Personale = source.clean_code_Personale
      );
"""


@asset(
    group_name="personale_map",
    compute_kind="mssql",
    deps=[
        AssetKey(["staging_infra_shared_dimensions"]),
        AssetKey(["personale", "stg_dim_Personale"]),
    ],
    tags={"domain": "personale", "layer": "maps", "module": "datawarehouse"},
    description=(
        "Assign dw_ek_Personale via IDENTITY, INSERT new CleanCodes from stg.dim_Personale"
    ),
)
def map_Personale(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Map table: Insert new staff persons into map.Personale."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run("map", "Personale", dagster_run_id=context.run_id, mode=config.mode)

    new_count = 0
    total_count = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(INSERT_SQL)
                new_count = cursor.rowcount
                conn.commit()

                cursor.execute("SELECT COUNT(*) FROM [map].[Personale]")
                total_count = cursor.fetchone()[0]
            finally:
                cursor.close()

        context.log.info(f"map.Personale: {new_count} inserted, {total_count} total")
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=new_count)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "new_rows": new_count,
            "total": total_count,
            "table": "map.Personale",
            "pattern": "INSERT (insert-only)",
            "mode": config.mode,
        }
    )
