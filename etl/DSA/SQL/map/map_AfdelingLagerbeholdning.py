# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Map: AfdelingLagerbeholdning
"""

import dagster as dg
from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC


@dg.asset(
    name="map_AfdelingLagerbeholdning",
    group_name="erp_map",
    compute_kind="mssql",
    deps=[dg.AssetKey(["erp", "stg_fct_AfdelingLagerbeholdning_ils"])],
    tags={"domain": "erp", "layer": "maps", "entity": "AfdelingLagerbeholdning"},
    description="Map INSERT for AfdelingLagerbeholdning.",
)
def map_AfdelingLagerbeholdning(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> dg.MaterializeResult:
    if config.mode != "delta":
        context.log.warning(
            f"Map asset running with mode={config.mode!r} — map tables always process "
            f"the entire upstream staging table regardless of mode."
        )

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "map",
        "AfdelingLagerbeholdning",
        dagster_run_id=context.run_id,
        mode=config.mode,
    )

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    f"""
                    INSERT INTO [map].[AfdelingLagerbeholdning] (
                        clean_code_AfdelingLagerbeholdning,
                        dw_timestamp_insert, dw_timestamp_update
                    )
                    SELECT DISTINCT
                        source.clean_code_AfdelingLagerbeholdning,
                        {WRITE_TIMESTAMP_UTC},
                        {WRITE_TIMESTAMP_UTC}
                    FROM [stg].[fct_AfdelingLagerbeholdning_ils] source
                    WHERE NOT EXISTS (
                        SELECT 1 FROM [map].[AfdelingLagerbeholdning] m
                        WHERE m.clean_code_AfdelingLagerbeholdning
                            = source.clean_code_AfdelingLagerbeholdning
                    );
                """
                )
                new_count = cursor.rowcount
                conn.commit()

                cursor.execute("SELECT COUNT(*) FROM [map].[AfdelingLagerbeholdning]")
                total_count = cursor.fetchone()[0]
            finally:
                cursor.close()

        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=new_count)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return dg.MaterializeResult(
        metadata={
            "new_rows": new_count,
            "total": total_count,
            "table": "map.AfdelingLagerbeholdning",
        }
    )
