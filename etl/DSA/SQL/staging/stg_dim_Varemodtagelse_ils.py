# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: Varemodtagelse from ILS (Dimension Layer)

Descriptive attributes of the ILS goods-receipt lines for map.Varemodtagelse and
dim.Varemodtagelse, selected from stg.pre_Varemodtagelse_ils.

Grain: one row per clean_code_Varemodtagelse (prrowid).

Text is trimmed with blanks as NULL and keeps its case. The invoice number is
partly free text and is stored as ILS holds it.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.ils_clean_code_shared import sql_norm_code

BUILD_SQL = f"""
    DROP TABLE IF EXISTS [stg].[dim_Varemodtagelse_ils];

    SELECT
        p.clean_code_Varemodtagelse,
        p.bk_prrowid,
        CAST({sql_norm_code("p.lgrlok")} AS NVARCHAR(16)) AS lokation,
        CAST({sql_norm_code("p.faknr")} AS NVARCHAR(30)) AS fakturanummer,
        CAST({sql_norm_code("p.batchnr")} AS NVARCHAR(24)) AS batchnummer,
        CAST({sql_norm_code("p.lotnr")} AS NVARCHAR(24)) AS lotnummer,
        CAST({sql_norm_code("p.beholder")} AS NVARCHAR(40)) AS beholder,
        CAST({sql_norm_code("p.varemodenh")} AS NVARCHAR(40)) AS modtageenhed,
        CAST({sql_norm_code("p.udlevenh")} AS NVARCHAR(40)) AS udleveringsenhed,
        CAST(p.sw_erstat AS BIT) AS sw_erstat,
        CAST({sql_norm_code("p.wmssendt")} AS NVARCHAR(16)) AS wms_sendt,
        p.delleverancenr AS delleverancenummer
    INTO [stg].[dim_Varemodtagelse_ils]
    FROM [stg].[pre_Varemodtagelse_ils] p;
"""

INDEX_SQL = """
    CREATE UNIQUE NONCLUSTERED INDEX IX_dim_varemodtagelse_ils_CleanCode
    ON [stg].[dim_Varemodtagelse_ils](clean_code_Varemodtagelse);
"""

COVERAGE_SQL = """
    SELECT
        COUNT(*),
        COUNT(lokation),
        COUNT(fakturanummer),
        COUNT(lotnummer)
    FROM [stg].[dim_Varemodtagelse_ils];
"""


@asset(
    key=AssetKey(["erp", "stg_dim_Varemodtagelse_ils"]),
    group_name="erp_staging",
    compute_kind="mssql",
    deps=[AssetKey(["erp", "pre_stg_Varemodtagelse_ils"])],
    tags={
        "domain": "erp",
        "layer": "dim",
        "source": "ils",
        "entity": "varemodtagelse",
    },
    description=(
        "Dimension staging for ILS goods-receipt lines — descriptive attributes for "
        "map/dim Varemodtagelse"
    ),
)
def stg_dim_Varemodtagelse_ils(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Dimension staging for ILS goods-receipt lines from stg.pre_Varemodtagelse_ils."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "stg", "dim_Varemodtagelse_ils", dagster_run_id=context.run_id, mode=config.mode
    )

    stats: tuple[int, ...] = (0, 0, 0, 0)

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(BUILD_SQL)
                cursor.execute(INDEX_SQL)
                conn.commit()

                cursor.execute(COVERAGE_SQL)
                stats = tuple(v or 0 for v in cursor.fetchone())
            finally:
                cursor.close()

        context.log.info(
            f"stg.dim_Varemodtagelse_ils: {stats[0]} rows ({stats[1]} with lokation, "
            f"{stats[2]} with fakturanummer, {stats[3]} with lotnummer)"
        )
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=stats[0])
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.dim_Varemodtagelse_ils",
            "row_count": stats[0],
            "has_lokation": stats[1],
            "has_fakturanummer": stats[2],
            "has_lotnummer": stats[3],
            "source_table": "stg.pre_Varemodtagelse_ils",
            "mode": config.mode,
            "layer": "dim (Layer 1)",
        }
    )
