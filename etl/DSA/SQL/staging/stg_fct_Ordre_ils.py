# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: Ordre from ILS (Fact Layer)

The header-level measures of the ILS order headers for fct.Ordre, selected from
stg.pre_Ordre_ils: freight and fee, which belong to the order and would be
counted once per line if they sat on the order lines. The order's creator and
last-updating user (with the date of the update) are staged here too.

Grain: one row per clean_code_Ordre (sgh, lgr, ordre).

All type conversions (date keys, measures) are done here; the map lookups live
in fct_Ordre.

Users are resolved from arc.ils_zz_oper, not from dim.ILSBruger. The creator
(bd_oprid) is matched on bruger_id, else on initials: ILS orders from before about
2014 carry the initials there. The last-updating user (bruger) is matched on
initials, else on bruger_id. A value that neither matches stages the CleanCode of
a derived user (dim_ILSBruger mints it from the same value) when it is at most 6
characters and not a list; a longer value, a list or a blank stages no CleanCode,
so the fact resolves it to -1.

bd_oprid holds CPR numbers on ILS orders from 2008-2013. The value is masked to
'[CPR-FORM]' before the lookup, so it never matches initials and never becomes a
derived user. The archive keeps the raw value, as it does for every ILS table.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.cpr_form_sql import CPR_FORM_MARKER
from DSA.SQL.common.dato_dimension import dato_key, dato_tid
from DSA.SQL.staging.stg_dim_ILSBruger import (
    ILSBRUGER_OPSLAG_CTES,
    sql_clean_code_ilsbruger,
    sql_ilsbruger_vaerdi,
    sql_join_ilsbruger_initialrolle,
    sql_join_ilsbruger_kaskade,
)

BUILD_SQL = f"""
    DROP TABLE IF EXISTS [stg].[fct_Ordre_ils];

    ;WITH {ILSBRUGER_OPSLAG_CTES},
    p AS (
        SELECT
            pre.*,
            {sql_ilsbruger_vaerdi("pre.bd_oprid")} AS opretter,
            {sql_ilsbruger_vaerdi("pre.bruger")} AS ajourfoerer
        FROM [stg].[pre_Ordre_ils] pre
    )
    SELECT
        p.clean_code_Ordre,
        CAST(p.prrowid AS NVARCHAR(100)) AS bk_prrowid,
        p.clean_code_Lager,
        p.clean_code_ILSLeverandoer,
        CAST({sql_clean_code_ilsbruger("opretter", "p.opretter")} AS NVARCHAR(100)) AS clean_code_ILSBruger_oprettet_af,
        CAST({sql_clean_code_ilsbruger("ajourfoert", "p.ajourfoerer")} AS NVARCHAR(100)) AS clean_code_ILSBruger_ajourfoert_af,
        {dato_key("p.orddto")} AS dw_ek_Dato_ordre,
        {dato_tid("p.orddto")} AS dato_tid_ordre,
        {dato_key("p.sysdato")} AS dw_ek_Dato_ajourfoert,
        {dato_tid("p.sysdato")} AS dato_tid_ajourfoert,
        CAST(p.fragtbel AS DECIMAL(17,2)) AS fragt_beloeb,
        CAST(p.gebyrbel AS DECIMAL(17,2)) AS gebyr_beloeb,
        {dato_tid("p.orddto")} AS dw_haendelsestidspunkt
    INTO [stg].[fct_Ordre_ils]
    FROM p
    {sql_join_ilsbruger_kaskade("p.opretter", "opretter")}
    {sql_join_ilsbruger_initialrolle("p.ajourfoerer", "ajourfoert")};
"""

INDEX_SQL = """
    CREATE UNIQUE CLUSTERED INDEX IX_fct_ordre_ils_PK
    ON [stg].[fct_Ordre_ils](clean_code_Ordre);
"""

# The creator values masked as CPR form are counted on the pre-staged row, which is
# one per order like this table; the staged table keeps only the CleanCode.
COVERAGE_SQL = f"""
    SELECT
        COUNT(*),
        COUNT(clean_code_Lager),
        COUNT(clean_code_ILSLeverandoer),
        SUM(CASE WHEN fragt_beloeb <> 0 THEN 1 ELSE 0 END),
        SUM(CASE WHEN gebyr_beloeb <> 0 THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_ILSBruger_oprettet_af IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_ILSBruger_ajourfoert_af IS NULL THEN 1 ELSE 0 END),
        (
            SELECT COUNT(*)
            FROM [stg].[pre_Ordre_ils] pre
            WHERE {sql_ilsbruger_vaerdi("pre.bd_oprid")} = '{CPR_FORM_MARKER}'
        )
    FROM [stg].[fct_Ordre_ils];
"""


@asset(
    key=AssetKey(["erp", "stg_fct_Ordre_ils"]),
    group_name="erp_staging",
    compute_kind="mssql",
    deps=[AssetKey(["erp", "pre_stg_Ordre_ils"]), AssetKey(["arc_ils_zz_oper"])],
    tags={
        "domain": "erp",
        "layer": "stg_fct",
        "source": "ils",
        "entity": "ordre",
    },
    description=(
        "Fact staging for ILS order headers — freight and fee per order with "
        "the order and update date keys and the creator and updating user, for fct_Ordre"
    ),
)
def stg_fct_Ordre_ils(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Fact staging for ILS order headers from stg.pre_Ordre_ils."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "stg", "fct_Ordre_ils", dagster_run_id=context.run_id, mode=config.mode
    )

    stats: tuple[int, ...] = (0,) * 8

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
            f"stg.fct_Ordre_ils: {stats[0]} rows "
            f"({stats[1]} with clean_code_Lager, {stats[2]} with clean_code_ILSLeverandoer, "
            f"{stats[3]} with freight, {stats[4]} with a fee; without user CleanCode: "
            f"oprettet_af={stats[5]}, ajourfoert_af={stats[6]}; "
            f"{stats[7]} creators masked as CPR form)"
        )
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=stats[0])
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.fct_Ordre_ils",
            "row_count": stats[0],
            "has_lager_clean": stats[1],
            "has_ilsleverandoer_clean": stats[2],
            "with_fragt": stats[3],
            "with_gebyr": stats[4],
            "without_ilsbruger_oprettet_af": stats[5],
            "without_ilsbruger_ajourfoert_af": stats[6],
            "oprettet_af_cpr_form_masked": stats[7],
            "source_tables": "stg.pre_Ordre_ils, arc.ils_zz_oper",
            "grain": "clean_code_Ordre (sgh, lgr, ordre)",
            "mode": config.mode,
            "layer": "stg_fct (Layer 1)",
        }
    )
