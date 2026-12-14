# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: Indkoeb from ILS (Fact Layer)

Posted ILS purchases (arc.ils_indkob) at one row per invoice line (prrowid), with
every CleanCode, date key and typed measure fct_Indkoeb needs; the map lookups
live in fct_Indkoeb.

The agreement is the one stamped on the order line when it was ordered. A blank
agreement number stages no clean_code_Aftale, so a purchase without an agreement
(aftale_nummer NULL) stays apart from one whose agreement is not found
(aftale_nummer set, dw_ek_Aftale = -1).

Users are resolved from arc.ils_zz_oper, not from dim.ILSBruger: bruger is matched
on initials, else on bruger_id; godkbruger on bruger_id, else on initials. A value
that neither matches stages the CleanCode of a derived user (dim_ILSBruger mints it
from the same value) when it is at most 6 characters and not a list; a longer value,
a list or a blank stages no CleanCode, so the fact resolves it to -1.

Delta: the lines whose archive row changed after the fct.Indkoeb checkpoint.
Decisions: etl/docs/contracts/beslutningslog_indkoeb.md.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager, resolve_min_checkpoint
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.dato_dimension import dato_key, dato_tid, dato_tid_med_sekunder
from DSA.SQL.common.ils_aftale_clean_code import sql_clean_code_aftale
from DSA.SQL.common.ils_clean_code_shared import (
    sql_clean_code_lager,
    sql_clean_code_rekvirent,
    sql_norm_code,
)
from DSA.SQL.common.ils_leverandoer_clean_code import sql_clean_code_ils_leverandoer
from DSA.SQL.common.ils_ordre_clean_code import sql_clean_code_ordre_reference
from DSA.SQL.staging.stg_dim_ILSBruger import (
    ILSBRUGER_OPSLAG_CTES,
    sql_clean_code_ilsbruger,
    sql_ilsbruger_vaerdi,
    sql_join_ilsbruger_initialrolle,
    sql_join_ilsbruger_kaskade,
)
from utils.sql.leverandoervare_ilsvare_sql import VNR_CC


def build_sql(delta: bool) -> str:
    """The staging SELECT INTO; ``delta`` binds the checkpoint as the only parameter."""
    touched = "\n        WHERE i.dw_timestamp_update > ?" if delta else ""
    return f"""
    ;WITH {ILSBRUGER_OPSLAG_CTES},
    src AS (
        SELECT
            CAST('INDKOB_' + i.prrowid AS NVARCHAR(100)) AS clean_code_Indkoeb,
            CAST(i.prrowid AS NVARCHAR(100)) AS bk_prrowid,
            {VNR_CC.format(col="i.vnr")} AS clean_code_ILSVare,
            {sql_clean_code_lager("i.sgh", "i.lgr")} AS clean_code_Lager,
            {sql_clean_code_rekvirent("i.sgh", "i.rnr")} AS clean_code_Rekvirent,
            {sql_clean_code_ils_leverandoer("i.lnr")} AS clean_code_ILSLeverandoer,
            CASE
                WHEN {sql_norm_code("i.aftale")} IS NOT NULL
                THEN {sql_clean_code_aftale("i.lnr", "i.aftale")}
            END AS clean_code_Aftale,
            {sql_clean_code_ordre_reference("i.sgh", "i.lgr", "i.ordre")} AS clean_code_Ordre,
            {sql_ilsbruger_vaerdi("i.bruger")} AS ajourfoerer,
            {sql_ilsbruger_vaerdi("i.godkbruger")} AS godkender,
            {dato_key("i.levdto")} AS dw_ek_Dato_modtagelse,
            {dato_tid("i.levdto")} AS dato_tid_modtagelse,
            {dato_key("i.fakdto")} AS dw_ek_Dato_faktura,
            {dato_tid("i.fakdto")} AS dato_tid_faktura,
            {dato_key("i.bgfdto")} AS dw_ek_Dato_bogfoering,
            {dato_tid("i.bgfdto")} AS dato_tid_bogfoering,
            {dato_key("i.godkdato")} AS dw_ek_Dato_godkendelse,
            {dato_tid_med_sekunder("i.godkdato", "i.godktid")} AS dato_tid_godkendelse,
            {dato_key("i.sysdato")} AS dw_ek_Dato_ajourfoert,
            {dato_tid("i.sysdato")} AS dato_tid_ajourfoert,
            CAST(i.fakant AS DECIMAL(18,3)) AS faktureret_antal,
            CAST(i.fakbel AS DECIMAL(17,2)) AS faktureret_beloeb,
            CAST(i.prismod AS DECIMAL(17,2)) AS faktureret_beloeb_modificeret,
            CAST(i.varerabbel AS DECIMAL(17,2)) AS varerabat,
            CAST(i.ordre AS NVARCHAR(20)) AS ordrenummer,
            CAST({sql_norm_code("i.faknr")} AS NVARCHAR(30)) AS fakturanummer,
            i.linie AS ordrelinje,
            CAST({sql_norm_code("i.aftale")} AS NVARCHAR(12)) AS aftale_nummer,
            CAST({sql_norm_code("i.godkstatus")} AS NVARCHAR(6)) AS godkendelsesstatus,
            {dato_tid("i.bgfdto")} AS dw_haendelsestidspunkt
        FROM [arc].[ils_indkob] i{touched}
    )
    SELECT
        src.clean_code_Indkoeb,
        src.bk_prrowid,
        src.clean_code_ILSVare,
        src.clean_code_Lager,
        src.clean_code_Rekvirent,
        src.clean_code_ILSLeverandoer,
        src.clean_code_Aftale,
        src.clean_code_Ordre,
        CAST({sql_clean_code_ilsbruger("ajourfoert", "src.ajourfoerer")} AS NVARCHAR(100)) AS clean_code_ILSBruger_ajourfoert_af,
        CAST({sql_clean_code_ilsbruger("godkendt", "src.godkender")} AS NVARCHAR(100)) AS clean_code_ILSBruger_godkendt_af,
        src.dw_ek_Dato_modtagelse,
        src.dato_tid_modtagelse,
        src.dw_ek_Dato_faktura,
        src.dato_tid_faktura,
        src.dw_ek_Dato_bogfoering,
        src.dato_tid_bogfoering,
        src.dw_ek_Dato_godkendelse,
        src.dato_tid_godkendelse,
        src.dw_ek_Dato_ajourfoert,
        src.dato_tid_ajourfoert,
        src.faktureret_antal,
        src.faktureret_beloeb,
        src.faktureret_beloeb_modificeret,
        src.varerabat,
        src.ordrenummer,
        src.fakturanummer,
        src.ordrelinje,
        src.aftale_nummer,
        src.godkendelsesstatus,
        src.dw_haendelsestidspunkt
    INTO [stg].[fct_Indkoeb_ils]
    FROM src
    {sql_join_ilsbruger_initialrolle("src.ajourfoerer", "ajourfoert")}
    {sql_join_ilsbruger_kaskade("src.godkender", "godkendt")};
"""


INDEX_SQL = """
    CREATE UNIQUE NONCLUSTERED INDEX IX_fct_indkoeb_ils_PK
    ON [stg].[fct_Indkoeb_ils](clean_code_Indkoeb);
"""

COVERAGE_SQL = """
    SELECT
        COUNT(*),
        SUM(CASE WHEN clean_code_ILSVare IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_Lager IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_Rekvirent IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_ILSLeverandoer IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_Ordre IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN aftale_nummer IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_ILSBruger_ajourfoert_af IS NULL THEN 1 ELSE 0 END),
        SUM(CASE WHEN clean_code_ILSBruger_godkendt_af IS NULL THEN 1 ELSE 0 END)
    FROM [stg].[fct_Indkoeb_ils];
"""


@asset(
    key=AssetKey(["erp", "stg_fct_Indkoeb_ils"]),
    group_name="erp_staging",
    compute_kind="mssql",
    deps=[AssetKey(["arc_ils_indkob"]), AssetKey(["arc_ils_zz_oper"])],
    tags={
        "domain": "erp",
        "layer": "stg_fct",
        "source": "ils",
        "entity": "indkoeb",
    },
    description=(
        "Fact staging for posted ILS purchases — one row per invoice line with "
        "CleanCodes, date keys and typed amounts, for fct_Indkoeb"
    ),
)
def stg_fct_Indkoeb_ils(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Fact staging for posted ILS purchases from arc.ils_indkob."""

    dfm = DfmManager(mssql_target_staging, context)

    checkpoint = resolve_min_checkpoint([dfm.get_checkpoint("fct", "Indkoeb")])
    if config.mode == "full_load":
        checkpoint = None

    run_ctx = dfm.start_dfm_run(
        "stg", "fct_Indkoeb_ils", dagster_run_id=context.run_id, mode=config.mode
    )

    stats: tuple[int, ...] = (0,) * 9

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute("DROP TABLE IF EXISTS [stg].[fct_Indkoeb_ils];")
                if checkpoint is not None:
                    context.log.info(f"Delta: invoice lines changed after {checkpoint}")
                    cursor.execute(build_sql(delta=True), (checkpoint,))
                else:
                    context.log.info("No checkpoint filter — full reconstruction from archive")
                    cursor.execute(build_sql(delta=False))
                cursor.execute(INDEX_SQL)
                conn.commit()

                cursor.execute(COVERAGE_SQL)
                stats = tuple(v or 0 for v in cursor.fetchone())
            finally:
                cursor.close()

        context.log.info(
            f"stg.fct_Indkoeb_ils: {stats[0]} rows (without CleanCode: ILSVare={stats[1]}, "
            f"Lager={stats[2]}, Rekvirent={stats[3]}, ILSLeverandoer={stats[4]}, "
            f"Ordre={stats[5]}; without agreement number: {stats[6]}; without user CleanCode: "
            f"ajourfoert_af={stats[7]}, godkendt_af={stats[8]})"
        )
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=stats[0])
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.fct_Indkoeb_ils",
            "row_count": stats[0],
            "without_ilsvare_clean": stats[1],
            "without_lager_clean": stats[2],
            "without_rekvirent_clean": stats[3],
            "without_ilsleverandoer_clean": stats[4],
            "without_ordre_clean": stats[5],
            "without_aftale_nummer": stats[6],
            "without_ilsbruger_ajourfoert_af": stats[7],
            "without_ilsbruger_godkendt_af": stats[8],
            "source_tables": "arc.ils_indkob, arc.ils_zz_oper",
            "grain": "clean_code_Indkoeb (prrowid)",
            "mode": config.mode,
            "checkpoint_filter": checkpoint if checkpoint else "none (full load)",
            "layer": "stg_fct (Layer 1)",
        }
    )
