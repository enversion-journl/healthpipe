# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: Varemodtagelse from ILS (Fact Layer)

ILS goods-receipt lines (stg.pre_Varemodtagelse_ils) at one row per receipt line,
with every CleanCode, date key and typed quantity fct_Varemodtagelse needs; the map
lookups live in fct_Varemodtagelse.

The receipt time is levdto plus levklk (seconds after midnight). The user who last
updated the line (bruger) holds initials, and login ids until 2020-06-16. It is
resolved from arc.ils_zz_oper on initials, else on bruger_id, as stg_fct_Indkoeb_ils
resolves its bruger. A value that neither matches stages the CleanCode of a derived
user (dim_ILSBruger mints it from the same value) when it is at most 6 characters and
not a list; a longer value, a list or a blank stages no CleanCode, so the fact
resolves it to -1.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.dato_dimension import dato_key, dato_tid, dato_tid_med_sekunder
from DSA.SQL.staging.stg_dim_ILSBruger import (
    ILSBRUGER_OPSLAG_CTES,
    sql_clean_code_ilsbruger,
    sql_ilsbruger_vaerdi,
    sql_join_ilsbruger_initialrolle,
)

BUILD_SQL = f"""
    DROP TABLE IF EXISTS [stg].[fct_Varemodtagelse_ils];

    ;WITH {ILSBRUGER_OPSLAG_CTES},
    p AS (
        SELECT
            pre.*,
            {sql_ilsbruger_vaerdi("pre.bruger")} AS ajourfoerer,
            {dato_key("pre.levdto")} AS dw_ek_Dato_modtagelse,
            {dato_tid_med_sekunder("pre.levdto", "pre.levklk")} AS dato_tid_modtagelse,
            {dato_key("pre.udlobdto")} AS dw_ek_Dato_udloeb,
            {dato_tid("pre.udlobdto")} AS dato_tid_udloeb,
            {dato_key("pre.sysdato")} AS dw_ek_Dato_ajourfoert,
            {dato_tid("pre.sysdato")} AS dato_tid_ajourfoert
        FROM [stg].[pre_Varemodtagelse_ils] pre
    )
    SELECT
        p.clean_code_Varemodtagelse,
        p.bk_prrowid,
        p.clean_code_Lager,
        p.clean_code_Ordre,
        p.clean_code_Ordrelinje,
        p.clean_code_ILSLeverandoer,
        p.clean_code_ILSVare,
        p.clean_code_Leverandoervare,
        CAST({sql_clean_code_ilsbruger("ajourfoert", "p.ajourfoerer")} AS NVARCHAR(100)) AS clean_code_ILSBruger_ajourfoert_af,
        p.dw_ek_Dato_modtagelse,
        p.dato_tid_modtagelse,
        p.dw_ek_Dato_udloeb,
        p.dato_tid_udloeb,
        p.dw_ek_Dato_ajourfoert,
        p.dato_tid_ajourfoert,
        CAST(p.modtant AS DECIMAL(18,3)) AS modtaget_antal,
        CAST(p.lagerantal AS DECIMAL(18,3)) AS lager_antal,
        CAST(p.ordre AS NVARCHAR(20)) AS ordrenummer,
        p.linie AS ordrelinje,
        p.dato_tid_modtagelse AS dw_haendelsestidspunkt
    INTO [stg].[fct_Varemodtagelse_ils]
    FROM p
    {sql_join_ilsbruger_initialrolle("p.ajourfoerer", "ajourfoert")};
"""

INDEX_SQL = """
    CREATE UNIQUE NONCLUSTERED INDEX IX_fct_varemodtagelse_ils_PK
    ON [stg].[fct_Varemodtagelse_ils](clean_code_Varemodtagelse);
"""

COVERAGE_SQL = """
    SELECT
        COUNT(*),
        SUM(CASE WHEN clean_code_Lager IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_Ordre IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_Ordrelinje IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_ILSLeverandoer IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_ILSVare IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_Leverandoervare IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_ILSBruger_ajourfoert_af IS NULL THEN 1 ELSE 0 END)
    FROM [stg].[fct_Varemodtagelse_ils];
"""


@asset(
    key=AssetKey(["erp", "stg_fct_Varemodtagelse_ils"]),
    group_name="erp_staging",
    compute_kind="mssql",
    deps=[AssetKey(["erp", "pre_stg_Varemodtagelse_ils"]), AssetKey(["arc_ils_zz_oper"])],
    tags={
        "domain": "erp",
        "layer": "stg_fct",
        "source": "ils",
        "entity": "varemodtagelse",
    },
    description=(
        "Fact staging for ILS goods-receipt lines — one row per receipt line with "
        "CleanCodes, date keys and typed quantities, for fct_Varemodtagelse"
    ),
)
def stg_fct_Varemodtagelse_ils(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Fact staging for ILS goods-receipt lines from stg.pre_Varemodtagelse_ils."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "stg", "fct_Varemodtagelse_ils", dagster_run_id=context.run_id, mode=config.mode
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
            f"stg.fct_Varemodtagelse_ils: {stats[0]} rows (without CleanCode: Lager={stats[1]}, "
            f"Ordre={stats[2]}, Ordrelinje={stats[3]}, ILSLeverandoer={stats[4]}, "
            f"ILSVare={stats[5]}, Leverandoervare={stats[6]}, "
            f"ILSBruger_ajourfoert_af={stats[7]})"
        )
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=stats[0])
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.fct_Varemodtagelse_ils",
            "row_count": stats[0],
            "without_lager_clean": stats[1],
            "without_ordre_clean": stats[2],
            "without_ordrelinje_clean": stats[3],
            "without_ilsleverandoer_clean": stats[4],
            "without_ilsvare_clean": stats[5],
            "without_leverandoervare_clean": stats[6],
            "without_ilsbruger_ajourfoert_af": stats[7],
            "source_tables": "stg.pre_Varemodtagelse_ils, arc.ils_zz_oper",
            "grain": "clean_code_Varemodtagelse (prrowid)",
            "mode": config.mode,
            "layer": "stg_fct (Layer 1)",
        }
    )
