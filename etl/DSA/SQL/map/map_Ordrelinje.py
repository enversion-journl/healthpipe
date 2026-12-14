# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Map Update: Ordrelinje

Assign dw_ek_Ordrelinje to ILS order lines via IDENTITY.
Reads the CleanCodes from stg.fct_Ordrelinje_ils and INSERTs the ones
map.Ordrelinje does not hold yet (insert-only). dw_ek_Ordrelinje is the PK of
fct.Ordrelinje; there is no dim.Ordrelinje.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

INSERT_SQL = f"""
    INSERT INTO [map].[Ordrelinje] (
        clean_code_Ordrelinje,
        dw_timestamp_insert,
        dw_timestamp_update
    )
    SELECT
        source.clean_code_Ordrelinje,
        {WRITE_TIMESTAMP_UTC},
        {WRITE_TIMESTAMP_UTC}
    FROM [stg].[fct_Ordrelinje_ils] source
    WHERE source.clean_code_Ordrelinje IS NOT NULL
      AND NOT EXISTS (
          SELECT 1
          FROM [map].[Ordrelinje] m
          WHERE m.clean_code_Ordrelinje = source.clean_code_Ordrelinje
      );
"""


@asset(
    group_name="erp_map",
    compute_kind="mssql",
    deps=[
        AssetKey(["staging_infra_erp"]),
        AssetKey(["erp", "stg_fct_Ordrelinje_ils"]),
    ],
    tags={"domain": "erp", "layer": "maps", "module": "datawarehouse"},
    description=(
        "Assign dw_ek_Ordrelinje via IDENTITY, INSERT new CleanCodes from stg.fct_Ordrelinje_ils"
    ),
)
def map_Ordrelinje(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Map table: Insert new ILS order lines into map.Ordrelinje."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "map", "Ordrelinje", dagster_run_id=context.run_id, mode=config.mode
    )

    new_count = 0
    total_count = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(INSERT_SQL)
                new_count = cursor.rowcount
                conn.commit()

                cursor.execute("SELECT COUNT(*) FROM [map].[Ordrelinje]")
                total_count = cursor.fetchone()[0]
            finally:
                cursor.close()

        context.log.info(f"map.Ordrelinje: {new_count} inserted, {total_count} total")
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=new_count)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "new_rows": new_count,
            "total": total_count,
            "table": "map.Ordrelinje",
            "pattern": "INSERT (insert-only)",
            "mode": config.mode,
        }
    )
