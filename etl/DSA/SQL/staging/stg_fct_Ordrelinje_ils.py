# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: Ordrelinje from ILS (Fact Layer)

The order lines for fct.Ordrelinje, selected from stg.pre_Ordrelinje_ils.
dbo.ordvare accumulates what has been ordered, delivered and invoiced on the line
itself. bestilt_ikke_leveret_antal is bestilt_antal - leveret_antal on a line
that is not closed for delivery (slutlev), else 0.

Grain: one row per clean_code_Ordrelinje (sgh, lgr, ordre, linie).

All type conversions (date keys, measures, flags) are done here, and so are the
CleanCodes the line only reaches through its order header's supplier (lnr):

* clean_code_Aftale: AFTALE_{lnr}_{aftale}, as map.Aftale holds it.
* clean_code_Leverandoervare: the supplier's CVR CleanCode (arc.ils_lev) +
  LEVVARE_{lvnr}, as map.Leverandoervare holds it.

Dates follow the dim.Dato convention: out-of-range dates (ILS holds e.g. years
1753 and 5106) land on the BEFORE/AFTER members, and the raw value is kept in
the dato_tid_* column. The map lookups live in fct_Ordrelinje.

The line's creator (oprini) and last-updating user (bruger) hold initials, and login
ids until 2020-06-16. They are resolved from arc.ils_zz_oper, not from dim.ILSBruger,
on initials, else on bruger_id, as stg_fct_Varemodtagelse_ils resolves its bruger. A
value that neither matches stages the CleanCode of a derived user (dim_ILSBruger mints
it from the same value) when it is at most 6 characters and not a list; a longer value,
a list or a blank stages no CleanCode, so the fact resolves it to -1. The update date
is the line's sysdato.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.dato_dimension import dato_key, dato_tid
from DSA.SQL.common.ils_aftale_clean_code import sql_clean_code_aftale
from DSA.SQL.common.ils_clean_code_shared import sql_norm_code
from DSA.SQL.staging.stg_dim_ILSBruger import (
    ILSBRUGER_OPSLAG_CTES,
    sql_clean_code_ilsbruger,
    sql_ilsbruger_vaerdi,
    sql_join_ilsbruger_initialrolle,
)
from utils.sql.leverandoervare_ilsvare_sql import LVNR_CC, VNR_CC, sql_lev_current_cte

ILSVARE_CLEAN_CODE_SQL = (
    "CASE\n"
    "    WHEN NULLIF(LTRIM(RTRIM(CAST(p.vnr AS NVARCHAR(100)))), '') IS NOT NULL\n"
    f"    THEN {VNR_CC.format(col='p.vnr')}\n"
    "    ELSE NULL\n"
    "END"
)

LEVERANDOERVARE_CLEAN_CODE_SQL = (
    "CASE\n"
    "    WHEN lev.clean_code_Kreditor IS NOT NULL\n"
    "     AND NULLIF(LTRIM(RTRIM(p.lvnr)), '') IS NOT NULL\n"
    f"    THEN lev.clean_code_Kreditor + '_' + {LVNR_CC.format(col='p.lvnr')}\n"
    "    ELSE NULL\n"
    "END"
)

# Line creation: oprdto is the date, oprtid the seconds after midnight.
OPRETTET_SQL = "DATEADD(SECOND, ISNULL(p.oprtid, 0), TRY_CONVERT(DATETIME2, p.oprdto))"


def _flag(column: str) -> str:
    """A bit flag; NULL (not stated) reads as 0."""
    return f"CAST(ISNULL(p.{column}, 0) AS BIT)"


BUILD_SQL = f"""
    DROP TABLE IF EXISTS [stg].[fct_Ordrelinje_ils];

    ;WITH{sql_lev_current_cte()},
    {ILSBRUGER_OPSLAG_CTES}
    SELECT
        p.clean_code_Ordrelinje,
        CAST(p.prrowid AS NVARCHAR(100)) AS bk_prrowid,
        p.clean_code_Ordre,
        {ILSVARE_CLEAN_CODE_SQL} AS clean_code_ILSVare,
        p.clean_code_Lager,
        p.clean_code_Rekvirent,
        {LEVERANDOERVARE_CLEAN_CODE_SQL} AS clean_code_Leverandoervare,
        {sql_clean_code_aftale(sql_norm_code('p.ordre_lnr'), sql_norm_code('p.aftale'))}
            AS clean_code_Aftale,
        p.clean_code_ILSLeverandoer,
        CAST({sql_clean_code_ilsbruger("oprettet", "u.opretter")} AS NVARCHAR(100)) AS clean_code_ILSBruger_oprettet_af,
        CAST({sql_clean_code_ilsbruger("ajourfoert", "u.ajourfoerer")} AS NVARCHAR(100)) AS clean_code_ILSBruger_ajourfoert_af,
        {dato_key("p.ordre_orddto")} AS dw_ek_Dato_ordre,
        {dato_tid("p.ordre_orddto")} AS dato_tid_ordre,
        {dato_key("p.levdto")} AS dw_ek_Dato_oensket_levering,
        {dato_tid("p.levdto")} AS dato_tid_oensket_levering,
        {dato_key(OPRETTET_SQL)} AS dw_ek_Dato_oprettet,
        {OPRETTET_SQL} AS dato_tid_oprettet,
        {dato_key("p.sysdato")} AS dw_ek_Dato_ajourfoert,
        {dato_tid("p.sysdato")} AS dato_tid_ajourfoert,
        CAST(p.bestant AS DECIMAL(18,3)) AS bestilt_antal,
        CAST(p.levant AS DECIMAL(18,3)) AS leveret_antal,
        CAST(p.fakant AS DECIMAL(18,3)) AS faktureret_antal,
        CAST(
            CASE WHEN ISNULL(p.slutlev, 0) = 0 THEN p.bestant - ISNULL(p.levant, 0) ELSE 0 END
            AS DECIMAL(18,3)
        ) AS bestilt_ikke_leveret_antal,
        CAST(p.enhpris AS DECIMAL(19,4)) AS pris_pr_basisenhed,
        {_flag("slutlev")} AS er_slutleveret,
        {_flag("slutfakt")} AS er_slutfaktureret,
        {_flag("haster")} AS er_haster,
        CAST({sql_norm_code("p.priskontrol")} AS NVARCHAR(4)) AS priskontrol,
        CAST({sql_norm_code("p.aftale")} AS NVARCHAR(12)) AS aftale_nummer,
        COALESCE({dato_tid("p.ordre_orddto")}, {OPRETTET_SQL}) AS dw_haendelsestidspunkt
    INTO [stg].[fct_Ordrelinje_ils]
    FROM [stg].[pre_Ordrelinje_ils] p
    LEFT JOIN lev_current lev
        ON lev.lnr = p.ordre_lnr
    CROSS APPLY (
        SELECT
            {sql_ilsbruger_vaerdi("p.oprini")} AS opretter,
            {sql_ilsbruger_vaerdi("p.bruger")} AS ajourfoerer
    ) u
    {sql_join_ilsbruger_initialrolle("u.opretter", "oprettet")}
    {sql_join_ilsbruger_initialrolle("u.ajourfoerer", "ajourfoert")};
"""

INDEX_SQL = """
    CREATE UNIQUE NONCLUSTERED INDEX IX_fct_ordrelinje_ils_PK
    ON [stg].[fct_Ordrelinje_ils](clean_code_Ordrelinje);
"""

COVERAGE_SQL = """
    SELECT
        COUNT(*),
        COUNT(clean_code_ILSVare),
        COUNT(clean_code_Lager),
        COUNT(clean_code_Rekvirent),
        COUNT(clean_code_Leverandoervare),
        COUNT(clean_code_Aftale),
        COUNT(clean_code_ILSLeverandoer),
        SUM(CASE WHEN clean_code_ILSBruger_oprettet_af IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_ILSBruger_ajourfoert_af IS NULL THEN 1 ELSE 0 END)
    FROM [stg].[fct_Ordrelinje_ils];
"""


@asset(
    key=AssetKey(["erp", "stg_fct_Ordrelinje_ils"]),
    group_name="erp_staging",
    compute_kind="mssql",
    deps=[
        AssetKey(["erp", "pre_stg_Ordrelinje_ils"]),
        AssetKey(["arc_ils_lev"]),
        AssetKey(["arc_ils_zz_oper"]),
    ],
    tags={
        "domain": "erp",
        "layer": "stg_fct",
        "source": "ils",
        "entity": "ordrelinje",
    },
    description=(
        "Fact staging for ILS order lines — quantities, unit price, flags, "
        "date keys and the creator and updating user per line, with the CleanCodes "
        "for fct_Ordrelinje"
    ),
)
def stg_fct_Ordrelinje_ils(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Fact staging for ILS order lines from stg.pre_Ordrelinje_ils."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "stg", "fct_Ordrelinje_ils", dagster_run_id=context.run_id, mode=config.mode
    )

    stats: tuple[int, ...] = (0,) * 9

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
            f"stg.fct_Ordrelinje_ils: {stats[0]} rows (CleanCodes: ILSVare={stats[1]}, "
            f"Lager={stats[2]}, Rekvirent={stats[3]}, Leverandoervare={stats[4]}, "
            f"Aftale={stats[5]}, ILSLeverandoer={stats[6]}; without user CleanCode: "
            f"oprettet_af={stats[7]}, ajourfoert_af={stats[8]})"
        )
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=stats[0])
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.fct_Ordrelinje_ils",
            "row_count": stats[0],
            "has_ilsvare_clean": stats[1],
            "has_lager_clean": stats[2],
            "has_rekvirent_clean": stats[3],
            "has_leverandoervare_clean": stats[4],
            "has_aftale_clean": stats[5],
            "has_ilsleverandoer_clean": stats[6],
            "without_ilsbruger_oprettet_af": stats[7],
            "without_ilsbruger_ajourfoert_af": stats[8],
            "source_tables": "stg.pre_Ordrelinje_ils, arc.ils_lev, arc.ils_zz_oper",
            "grain": "clean_code_Ordrelinje (sgh, lgr, ordre, linie)",
            "mode": config.mode,
            "layer": "stg_fct (Layer 1)",
        }
    )
