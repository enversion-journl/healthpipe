# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Pre-Staging Asset: Ordrelinje from ILS

Order lines (arc.ils_ordvare) at the grain (sgh, lgr, ordre, linie), one row per
clean_code_Ordrelinje, joined to their order header (arc.ils_ordh) for the
header-level attributes the line itself does not carry: the supplier (lnr) and
the order date (orddto). Feeds stg_fct_Ordrelinje_ils. The line's own creator (oprini)
and last-updating user (bruger) are staged as they stand; stg_fct_Ordrelinje_ils
resolves them.

Header join: on clean_code_Ordre, i.e. on (sgh, lgr, ordre) — sgh and lgr stay in
the condition. A line whose sgh/lgr differ from every header of its order number
finds no header: har_ordrehoved = 0, and its header-derived keys are NULL (-1
downstream). The header winner per order is picked with ORDH_WINNER_ORDER_BY,
as in pre_stg_Ordre_ils.

arc.ils_ordvare is keyed on prrowid, so two source rows can share a line. Should
they, the latest sysdato wins, then pro2modified, then the latest archive update;
prrowid breaks the remaining tie.

Delta: a line is restaged when any of its archive rows changed after the fct
checkpoint, when its order header changed (the header carries the line's
supplier and order date), or when that supplier changed in arc.ils_lev (its CVR
spells the line's Leverandoervare key in staging). The winner is then picked among ALL the line's
archive rows, so a delta run picks the same winner as a full load.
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
from DSA.SQL.common.ils_clean_code_shared import (
    sql_clean_code_lager,
    sql_clean_code_rekvirent,
    sql_norm_code,
)
from DSA.SQL.common.ils_leverandoer_clean_code import sql_clean_code_ils_leverandoer
from DSA.SQL.common.ils_ordre_clean_code import (
    ORDH_WINNER_ORDER_BY,
    sql_clean_code_ordre,
    sql_clean_code_ordrelinje,
)

ORDRELINJE_CLEAN_CODE_SQL = sql_clean_code_ordrelinje("v.sgh", "v.lgr", "v.ordre", "v.linie")
LINE_ORDRE_CLEAN_CODE_SQL = sql_clean_code_ordre("v.sgh", "v.lgr", "v.ordre")
HEADER_ORDRE_CLEAN_CODE_SQL = sql_clean_code_ordre("o.sgh", "o.lgr", "o.ordre")

# The requisitioner's hospital is sgh_rnr when ILS states it, else the line's sgh.
REKVIRENT_CLEAN_CODE_SQL = sql_clean_code_rekvirent(
    f"COALESCE({sql_norm_code('r.sgh_rnr')}, r.sgh)", "r.rnr"
)


def build_sql(delta: bool) -> str:
    """The pre-staging SELECT INTO; ``delta`` binds the checkpoint three times.

    Once each for the lines, their headers and the headers' suppliers.
    """
    touched = (
        f"""
        AND clean_code_Ordrelinje IN (
            SELECT {ORDRELINJE_CLEAN_CODE_SQL}
            FROM [arc].[ils_ordvare] v
            WHERE v.dw_timestamp_update > ?
            UNION
            SELECT {ORDRELINJE_CLEAN_CODE_SQL}
            FROM [arc].[ils_ordvare] v
            INNER JOIN [arc].[ils_ordh] o
                ON o.ordre = v.ordre
            WHERE o.dw_timestamp_update > ?
            UNION
            SELECT {ORDRELINJE_CLEAN_CODE_SQL}
            FROM [arc].[ils_ordvare] v
            INNER JOIN [arc].[ils_ordh] o
                ON o.ordre = v.ordre
            INNER JOIN [arc].[ils_lev] l
                ON l.lnr = o.lnr
            WHERE l.dw_timestamp_update > ?
        )"""
        if delta
        else ""
    )
    return f"""
    ;WITH hdr_src AS (
        SELECT
            {HEADER_ORDRE_CLEAN_CODE_SQL} AS clean_code_Ordre,
            o.lnr,
            o.orddto,
            ROW_NUMBER() OVER (
                PARTITION BY {HEADER_ORDRE_CLEAN_CODE_SQL}
                ORDER BY {ORDH_WINNER_ORDER_BY}
            ) AS rn
        FROM [arc].[ils_ordh] o
    ),
    hdr AS (
        SELECT clean_code_Ordre, lnr, orddto
        FROM hdr_src
        WHERE rn = 1 AND clean_code_Ordre IS NOT NULL
    ),
    src AS (
        SELECT
            v.*,
            {ORDRELINJE_CLEAN_CODE_SQL} AS clean_code_Ordrelinje,
            {LINE_ORDRE_CLEAN_CODE_SQL} AS clean_code_Ordre
        FROM [arc].[ils_ordvare] v
    ),
    ranked AS (
        SELECT
            src.*,
            ROW_NUMBER() OVER (
                PARTITION BY clean_code_Ordrelinje
                ORDER BY sysdato DESC, pro2modified DESC, dw_timestamp_update DESC, prrowid ASC
            ) AS rn
        FROM src
        WHERE clean_code_Ordrelinje IS NOT NULL{touched}
    )
    SELECT
        r.clean_code_Ordrelinje,
        r.clean_code_Ordre,
        CAST(CASE WHEN h.clean_code_Ordre IS NOT NULL THEN 1 ELSE 0 END AS BIT) AS har_ordrehoved,
        {sql_clean_code_lager("r.sgh", "r.lgr")} AS clean_code_Lager,
        {REKVIRENT_CLEAN_CODE_SQL} AS clean_code_Rekvirent,
        {sql_clean_code_ils_leverandoer("h.lnr")} AS clean_code_ILSLeverandoer,
        h.lnr AS ordre_lnr,
        h.orddto AS ordre_orddto,
        r.prrowid,
        r.sgh,
        r.lgr,
        r.ordre,
        r.linie,
        r.vnr,
        r.aftale,
        r.sgh_rnr,
        r.rnr,
        r.lvnr,
        r.levdto,
        r.oprdto,
        r.oprtid,
        r.bestant,
        r.levant,
        r.fakant,
        r.enhpris,
        r.slutlev,
        r.slutfakt,
        r.haster,
        r.priskontrol,
        r.oprini,
        r.bruger,
        r.sysdato,
        r.dw_timestamp_update
    INTO [stg].[pre_Ordrelinje_ils]
    FROM ranked r
    LEFT JOIN hdr h
        ON h.clean_code_Ordre = r.clean_code_Ordre
    WHERE r.rn = 1;
"""


INDEX_SQL = """
    CREATE UNIQUE NONCLUSTERED INDEX IX_pre_ordrelinje_ils_PK
    ON [stg].[pre_Ordrelinje_ils](clean_code_Ordrelinje);
"""

# Source rows the grain drops: no order or line number, or a second row for the same line.
DROPPED_SQL = f"""
    SELECT
        SUM(CASE WHEN clean_code_Ordrelinje IS NULL THEN 1 ELSE 0 END),
        COUNT(clean_code_Ordrelinje) - COUNT(DISTINCT clean_code_Ordrelinje)
    FROM (
        SELECT {ORDRELINJE_CLEAN_CODE_SQL} AS clean_code_Ordrelinje
        FROM [arc].[ils_ordvare] v
    ) c;
"""

# Staged lines that found no order header on (sgh, lgr, ordre).
WITHOUT_HEADER_SQL = """
    SELECT SUM(CASE WHEN har_ordrehoved = 0 THEN 1 ELSE 0 END)
    FROM [stg].[pre_Ordrelinje_ils];
"""


@asset(
    key=AssetKey(["erp", "pre_stg_Ordrelinje_ils"]),
    group_name="erp_pre_staging",
    compute_kind="mssql",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    deps=[AssetKey(["arc_ils_ordvare"]), AssetKey(["arc_ils_ordh"]), AssetKey(["arc_ils_lev"])],
    tags={
        "domain": "erp",
        "layer": "pre_stg",
        "source": "ils",
        "entity": "ordrelinje",
    },
    description=(
        "Pre-staging for ILS order lines from arc.ils_ordvare at one row per "
        "(sgh, lgr, ordre, linie), joined to the order header (arc.ils_ordh) for "
        "supplier and order date."
    ),
)
def pre_stg_Ordrelinje_ils(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Pre-staging for ILS order lines with grain-level deduplication."""

    dfm = DfmManager(mssql_target_staging, context)

    # Delta filter from the downstream checkpoint (fct.Ordrelinje is the only owner).
    min_checkpoint = resolve_min_checkpoint([dfm.get_checkpoint("fct", "Ordrelinje")])
    if config.mode == "full_load":
        min_checkpoint = None

    run_ctx = dfm.start_dfm_run(
        "pre_stg", "pre_Ordrelinje_ils", dagster_run_id=context.run_id, mode=config.mode
    )

    row_count = 0
    without_key = 0
    duplicate_linje = 0
    without_header = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute("DROP TABLE IF EXISTS [stg].[pre_Ordrelinje_ils];")
                if min_checkpoint is not None:
                    context.log.info(
                        f"Delta: lines, headers or suppliers touched after {min_checkpoint}"
                    )
                    cursor.execute(build_sql(delta=True), (min_checkpoint,) * 3)
                else:
                    context.log.info("No checkpoint filter — full reconstruction from archive")
                    cursor.execute(build_sql(delta=False))
                cursor.execute(INDEX_SQL)
                conn.commit()

                cursor.execute("SELECT COUNT(*) FROM [stg].[pre_Ordrelinje_ils]")
                row_count = cursor.fetchone()[0]

                cursor.execute(DROPPED_SQL)
                dropped = cursor.fetchone()
                without_key = dropped[0] or 0
                duplicate_linje = dropped[1] or 0

                cursor.execute(WITHOUT_HEADER_SQL)
                without_header = cursor.fetchone()[0] or 0
            finally:
                cursor.close()

        context.log.info(
            f"stg.pre_Ordrelinje_ils: {row_count} rows, {without_header} without an order "
            f"header (archive: {without_key} rows without an order or line number, "
            f"{duplicate_linje} duplicate rows per line)"
        )
        if duplicate_linje > 0:
            context.log.warning(
                f"{duplicate_linje} archive rows share (sgh, lgr, ordre, linie) with another "
                "row; the latest sysdato wins"
            )
        if without_header > 0:
            context.log.warning(
                f"{without_header} order lines found no order header on (sgh, lgr, ordre); "
                "their order, supplier, supplier-item, agreement and order-date keys resolve to -1"
            )
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=row_count)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.pre_Ordrelinje_ils",
            "row_count": row_count,
            "lines_without_ordrehoved": without_header,
            "archive_rows_without_key": without_key,
            "archive_duplicate_rows_per_linje": duplicate_linje,
            "source_tables": "arc.ils_ordvare, arc.ils_ordh, arc.ils_lev",
            "grain": "clean_code_Ordrelinje (sgh, lgr, ordre, linie)",
            "mode": config.mode,
            "checkpoint_filter": min_checkpoint if min_checkpoint else "none (full load)",
            "layer": "pre_stg",
        }
    )
