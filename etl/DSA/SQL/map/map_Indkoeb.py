# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Map Update: Indkoeb

Assign dw_ek_Indkoeb via IDENTITY using clean_code_Indkoeb as natural key.
Grain: one posted ILS invoice line — CleanCode format INDKOB_{prrowid}.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC


@asset(
    group_name="erp_map",
    compute_kind="mssql",
    deps=[AssetKey(["erp", "stg_fct_Indkoeb_ils"])],
    tags={"domain": "erp", "layer": "maps", "module": "datawarehouse"},
    description="Assign dw_ek_Indkoeb via IDENTITY using clean_code_Indkoeb as natural key",
)
def map_Indkoeb(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Map table maintenance: Insert new clean_code_Indkoeb values into map.Indkoeb."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "map",
        "Indkoeb",
        dagster_run_id=context.run_id,
        mode=config.mode,
    )

    new_count = 0
    total_count = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                context.log.info("Starting Indkoeb map update from stg.fct_Indkoeb_ils...")

                cursor.execute("SELECT COUNT(*) FROM [stg].[fct_Indkoeb_ils]")
                stg_count = cursor.fetchone()[0]
                context.log.info(f"stg.fct_Indkoeb_ils has {stg_count} rows")

                cursor.execute(
                    f"""
                INSERT INTO [map].[Indkoeb] (
                    clean_code_Indkoeb,
                    dw_timestamp_insert,
                    dw_timestamp_update
                )
                SELECT DISTINCT
                    s.clean_code_Indkoeb,
                    {WRITE_TIMESTAMP_UTC},
                    {WRITE_TIMESTAMP_UTC}
                FROM [stg].[fct_Indkoeb_ils] s
                WHERE s.clean_code_Indkoeb IS NOT NULL
                  AND s.clean_code_Indkoeb <> ''
                  AND NOT EXISTS (
                      SELECT 1
                      FROM [map].[Indkoeb] m
                      WHERE m.clean_code_Indkoeb = s.clean_code_Indkoeb
                  );
            """
                )

                new_count = cursor.rowcount
                conn.commit()

                cursor.execute("SELECT COUNT(*) FROM [map].[Indkoeb]")
                total_count = cursor.fetchone()[0]

                context.log.info(
                    f"Map update complete: {new_count} new, {total_count} total Indkoeb entries"
                )
            finally:
                cursor.close()

        dfm.complete_dfm_run(run_ctx.log_id, checkpoint_after=None, rows_affected=new_count)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "new_rows": new_count,
            "total_rows": total_count,
            "table": "map.Indkoeb",
            "natural_key": "clean_code_Indkoeb",
            "source_table": "stg.fct_Indkoeb_ils",
            "mode": config.mode,
        }
    )
