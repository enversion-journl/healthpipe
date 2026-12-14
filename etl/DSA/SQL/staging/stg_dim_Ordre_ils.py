# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: Ordre from ILS (Dimension Layer)

Descriptive attributes of the ILS order headers for map.Ordre and dim.Ordre,
selected from stg.pre_Ordre_ils.

Grain: one row per clean_code_Ordre (sgh, lgr, ordre).

Codes are trimmed with blanks as NULL, and upper-cased where ILS users write
them in either case (lager, leverandoer, status). The order number is carried as
text: it identifies the order and is not a quantity.

The users that created and last updated the order, and the update date, are not
here: they are roles of the order event and sit on fct.Ordre (stg_fct_Ordre_ils).
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.ils_clean_code_shared import sql_norm_code

BUILD_SQL = f"""
    DROP TABLE IF EXISTS [stg].[dim_Ordre_ils];

    SELECT
        p.clean_code_Ordre,
        CAST(p.prrowid AS NVARCHAR(100)) AS bk_prrowid,
        CAST(p.ordre AS NVARCHAR(20)) AS ordrenummer,
        CAST({sql_norm_code("p.sgh")} AS NVARCHAR(8)) AS sygehus,
        CAST(UPPER({sql_norm_code("p.lgr")}) AS NVARCHAR(8)) AS lager,
        CAST(UPPER({sql_norm_code("p.lnr")}) AS NVARCHAR(20)) AS leverandoernummer,
        CAST(p.orddto AS DATE) AS ordredato,
        CAST(UPPER({sql_norm_code("p.ordstat")}) AS NVARCHAR(4)) AS ordrestatus
    INTO [stg].[dim_Ordre_ils]
    FROM [stg].[pre_Ordre_ils] p;
"""

INDEX_SQL = """
    CREATE UNIQUE CLUSTERED INDEX IX_dim_ordre_ils_CleanCode
    ON [stg].[dim_Ordre_ils](clean_code_Ordre);
"""

COVERAGE_SQL = """
    SELECT
        COUNT(*),
        COUNT(ordrestatus),
        COUNT(ordredato)
    FROM [stg].[dim_Ordre_ils];
"""


@asset(
    key=AssetKey(["erp", "stg_dim_Ordre_ils"]),
    group_name="erp_staging",
    compute_kind="mssql",
    deps=[AssetKey(["erp", "pre_stg_Ordre_ils"])],
    tags={
        "domain": "erp",
        "layer": "dim",
        "source": "ils",
        "entity": "ordre",
    },
    description=(
        "Dimension staging for ILS order headers — identifiers and descriptive "
        "attributes for map/dim Ordre"
    ),
)
def stg_dim_Ordre_ils(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Dimension staging for ILS order headers from stg.pre_Ordre_ils."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "stg", "dim_Ordre_ils", dagster_run_id=context.run_id, mode=config.mode
    )

    stats: tuple[int, ...] = (0, 0, 0)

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
            f"stg.dim_Ordre_ils: {stats[0]} rows "
            f"({stats[1]} with ordrestatus, {stats[2]} with ordredato)"
        )
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=stats[0])
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.dim_Ordre_ils",
            "row_count": stats[0],
            "has_ordrestatus": stats[1],
            "has_ordredato": stats[2],
            "source_table": "stg.pre_Ordre_ils",
            "mode": config.mode,
            "layer": "dim (Layer 1)",
        }
    )
