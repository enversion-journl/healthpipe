# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Pre-Staging Asset: Varemodtagelse from ILS

Goods-receipt lines (arc.ils_ordvlev) at one row per prrowid, with the CleanCodes
that stg_dim_Varemodtagelse_ils and stg_fct_Varemodtagelse_ils need.

The supplier comes from the receipt's order header: the arc.ils_ordh row that
pre_stg_Ordre_ils keeps for (sgh, lgr, ordre), and through lev_current that
supplier's CVR for the supplier item. The supplier number itself is not staged. A
receipt without an order number (0 or NULL) gets no order, supplier or supplier
item, and a receipt without a line number (0 or NULL) no order line.

Delta: the receipts whose archive row changed after the MIN of the dim/fct
checkpoints, plus the receipts on orders whose header changed and on order lines
that changed, so a receipt staged before its header or order line reached the
archive, or whose order changed supplier, is restaged. A change to a supplier's CVR
alone does not restage its receipts.

Decisions: etl/docs/contracts/beslutningslog_varemodtagelse.md.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager, resolve_min_checkpoint
from core.resources import MSSQLResource
from dagster import (
    AssetExecutionContext,
    AssetKey,
    MaterializeResult,
    RetryPolicy,
    asset,
)
from DSA.SQL.common.ils_clean_code_shared import sql_clean_code_lager
from DSA.SQL.common.ils_leverandoer_clean_code import sql_clean_code_ils_leverandoer
from DSA.SQL.common.ils_ordre_clean_code import (
    ORDH_WINNER_ORDER_BY,
    sql_clean_code_ordre,
    sql_clean_code_ordre_reference,
    sql_clean_code_ordrelinje_reference,
)
from utils.sql.leverandoervare_ilsvare_sql import LVNR_CC, VNR_CC, sql_lev_current_cte


def build_sql(delta: bool) -> str:
    """The pre-staging SELECT INTO; ``delta`` binds the checkpoint for receipts, headers, lines."""
    touched = (
        """
    touched AS (
        SELECT v.prrowid
        FROM [arc].[ils_ordvlev] v
        WHERE v.dw_timestamp_update > ?
        UNION
        SELECT v.prrowid
        FROM [arc].[ils_ordvlev] v
        INNER JOIN [arc].[ils_ordh] o
            ON o.sgh = v.sgh AND o.lgr = v.lgr AND o.ordre = v.ordre
        WHERE v.ordre <> 0
          AND o.dw_timestamp_update > ?
        UNION
        SELECT v.prrowid
        FROM [arc].[ils_ordvlev] v
        INNER JOIN [arc].[ils_ordvare] w
            ON w.sgh = v.sgh AND w.lgr = v.lgr AND w.ordre = v.ordre AND w.linie = v.linie
        WHERE v.ordre <> 0
          AND v.linie <> 0
          AND w.dw_timestamp_update > ?
    ),"""
        if delta
        else ""
    )
    touched_filter = "\n        WHERE v.prrowid IN (SELECT prrowid FROM touched)" if delta else ""
    return f"""
    ;WITH{sql_lev_current_cte()},{touched}
    src AS (
        SELECT
            v.*,
            {sql_clean_code_ordre_reference("v.sgh", "v.lgr", "v.ordre")} AS clean_code_Ordre,
            {sql_clean_code_ordrelinje_reference("v.sgh", "v.lgr", "v.ordre", "v.linie")}
                AS clean_code_Ordrelinje
        FROM [arc].[ils_ordvlev] v{touched_filter}
    ),
    ordre_vinder AS (
        SELECT ranked.clean_code_Ordre, ranked.lnr
        FROM (
            SELECT
                h.*,
                ROW_NUMBER() OVER (
                    PARTITION BY h.clean_code_Ordre
                    ORDER BY {ORDH_WINNER_ORDER_BY}
                ) AS rn
            FROM (
                SELECT
                    o.*,
                    {sql_clean_code_ordre("o.sgh", "o.lgr", "o.ordre")} AS clean_code_Ordre
                FROM [arc].[ils_ordh] o
            ) h
            WHERE h.clean_code_Ordre IN (SELECT clean_code_Ordre FROM src)
        ) ranked
        WHERE ranked.rn = 1
    ),
    enriched AS (
        SELECT
            src.*,
            {sql_clean_code_lager("src.sgh", "src.lgr")} AS clean_code_Lager,
            {sql_clean_code_ils_leverandoer("ov.lnr")} AS clean_code_ILSLeverandoer,
            CASE
                WHEN lc.clean_code_Kreditor IS NOT NULL
                     AND LTRIM(RTRIM(src.[lvnr##1])) <> ''
                THEN lc.clean_code_Kreditor + '_' + {LVNR_CC.format(col="src.[lvnr##1]")}
            END AS clean_code_Leverandoervare
        FROM src
        LEFT JOIN ordre_vinder ov
            ON ov.clean_code_Ordre = src.clean_code_Ordre
        LEFT JOIN lev_current lc
            ON lc.lnr = ov.lnr
    )
    SELECT
        CAST('ORDVLEV_' + e.prrowid AS NVARCHAR(100)) AS clean_code_Varemodtagelse,
        CAST(e.prrowid AS NVARCHAR(100)) AS bk_prrowid,
        e.clean_code_Lager,
        e.clean_code_Ordre,
        e.clean_code_Ordrelinje,
        e.clean_code_ILSLeverandoer,
        {VNR_CC.format(col="e.vnr")} AS clean_code_ILSVare,
        e.clean_code_Leverandoervare,
        e.ordre,
        e.linie,
        e.levdto,
        e.levklk,
        e.modtant,
        e.lagerantal,
        e.udlobdto,
        e.sysdato,
        e.bruger,
        e.lgrlok,
        e.faknr,
        e.batchnr,
        e.lotnr,
        e.beholder,
        e.varemodenh,
        e.udlevenh,
        e.sw_erstat,
        e.wmssendt,
        e.delleverancenr,
        e.dw_timestamp_update
    INTO [stg].[pre_Varemodtagelse_ils]
    FROM enriched e;
"""


# Grain guard: the run fails if the order-header join ever duplicates a receipt.
INDEX_SQL = """
    CREATE UNIQUE NONCLUSTERED INDEX IX_pre_varemodtagelse_ils_PK
    ON [stg].[pre_Varemodtagelse_ils](clean_code_Varemodtagelse);
"""


@asset(
    key=AssetKey(["erp", "pre_stg_Varemodtagelse_ils"]),
    group_name="erp_pre_staging",
    compute_kind="mssql",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    deps=[
        AssetKey(["arc_ils_ordvlev"]),
        AssetKey(["arc_ils_ordh"]),
        AssetKey(["arc_ils_ordvare"]),
        AssetKey(["arc_ils_lev"]),
    ],
    tags={
        "domain": "erp",
        "layer": "pre_stg",
        "source": "ils",
        "entity": "varemodtagelse",
    },
    description=(
        "Pre-staging for ILS goods-receipt lines from arc.ils_ordvlev at one row per "
        "prrowid, with the supplier taken from the order header in arc.ils_ordh."
    ),
)
def pre_stg_Varemodtagelse_ils(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Pre-staging for ILS goods-receipt lines with the order-header enrichment."""

    dfm = DfmManager(mssql_target_staging, context)

    dim_checkpoint = dfm.get_checkpoint("dim", "Varemodtagelse")
    fct_checkpoint = dfm.get_checkpoint("fct", "Varemodtagelse")
    context.log.info(
        "DFM-checkpoints: dim.Varemodtagelse=%s, fct.Varemodtagelse=%s",
        dim_checkpoint,
        fct_checkpoint,
    )
    min_checkpoint = resolve_min_checkpoint([dim_checkpoint, fct_checkpoint])
    if config.mode == "full_load":
        min_checkpoint = None

    run_ctx = dfm.start_dfm_run(
        "pre_stg", "pre_Varemodtagelse_ils", dagster_run_id=context.run_id, mode=config.mode
    )

    row_count = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute("DROP TABLE IF EXISTS [stg].[pre_Varemodtagelse_ils];")
                if min_checkpoint is not None:
                    context.log.info(
                        f"Delta: receipts, order headers and order lines touched after "
                        f"{min_checkpoint}"
                    )
                    cursor.execute(build_sql(delta=True), (min_checkpoint,) * 3)
                else:
                    context.log.info("No checkpoint filter — full reconstruction from archive")
                    cursor.execute(build_sql(delta=False))
                cursor.execute(INDEX_SQL)
                conn.commit()

                cursor.execute("SELECT COUNT(*) FROM [stg].[pre_Varemodtagelse_ils]")
                row_count = cursor.fetchone()[0]
            finally:
                cursor.close()

        context.log.info(f"stg.pre_Varemodtagelse_ils: {row_count} rows")
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=row_count)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.pre_Varemodtagelse_ils",
            "row_count": row_count,
            "source_tables": "arc.ils_ordvlev, arc.ils_ordh, arc.ils_ordvare, arc.ils_lev",
            "grain": "clean_code_Varemodtagelse (prrowid)",
            "mode": config.mode,
            "checkpoint_filter": min_checkpoint if min_checkpoint else "none (full load)",
            "layer": "pre_stg",
        }
    )
