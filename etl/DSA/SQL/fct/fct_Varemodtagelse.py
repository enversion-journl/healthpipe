# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Fact Update: Varemodtagelse

ILS goods-receipt lines (dbo.ordvlev): one row per receipt line. Reads
stg.fct_Varemodtagelse_ils, which holds the precomputed date keys and typed
quantities; this asset only resolves CleanCodes to DW_EKs and MERGEs.
dw_ek_Varemodtagelse is the shared PK with dim.Varemodtagelse via map.Varemodtagelse.

A dimension miss becomes -1 and is logged as a warning for the run's lines. A
receipt without an order number has no order, order line, supplier or supplier item
by design, a receipt without a line number has no order line, and lvnr##1 is mostly
blank, so those -1 counts are logged without a warning. An order or order line that
map.Ordre or map.Ordrelinje does not hold for the receipt's warehouse warns, and so
do a resolved order whose supplier map.ILSLeverandoer does not hold and a supplier
item (CVR + lvnr##1) that map.Leverandoervare does not hold. A user CleanCode that
map.ILSBruger does not hold raises (check_ilsbruger_mapped): the map is insert-only,
so a full_load can stage a user that map_ILSBruger has not minted yet.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.ilsbruger_map_guard import check_ilsbruger_mapped
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

# Everything the MERGE writes apart from the key.
FACT_COLUMNS: tuple[str, ...] = (
    "clean_code_Varemodtagelse",
    "bk_prrowid",
    "dw_ek_Lager",
    "dw_ek_Ordre",
    "dw_ek_Ordrelinje",
    "dw_ek_ILSLeverandoer",
    "dw_ek_ILSVare",
    "dw_ek_Leverandoervare",
    "dw_ek_ILSBruger_ajourfoert_af",
    "dw_ek_Dato_modtagelse",
    "dato_tid_modtagelse",
    "dw_ek_Dato_udloeb",
    "dato_tid_udloeb",
    "dw_ek_Dato_ajourfoert",
    "dato_tid_ajourfoert",
    "modtaget_antal",
    "lager_antal",
    "ordrenummer",
    "ordrelinje",
    "dw_haendelsestidspunkt",
)

# FK column -> -1 count position in BATCH_FK_STATS_SQL (after the row count); each warns.
_FK_MISSES: tuple[str, ...] = (
    "dw_ek_Lager",
    "dw_ek_ILSVare",
    "dw_ek_ILSBruger_ajourfoert_af",
    "dw_ek_Dato_modtagelse",
)

RESOLVE_SQL = """
    DROP TABLE IF EXISTS #Varemodtagelse_Facts;

    SELECT
        varemodtagelse_map.dw_ek_Varemodtagelse,
        src.clean_code_Varemodtagelse,
        src.bk_prrowid,
        COALESCE(lager_map.dw_ek_Lager, -1) AS dw_ek_Lager,
        COALESCE(ordre_map.dw_ek_Ordre, -1) AS dw_ek_Ordre,
        COALESCE(linje_map.dw_ek_Ordrelinje, -1) AS dw_ek_Ordrelinje,
        COALESCE(lev_map.dw_ek_ILSLeverandoer, -1) AS dw_ek_ILSLeverandoer,
        COALESCE(vare_map.dw_ek_ILSVare, -1) AS dw_ek_ILSVare,
        COALESCE(levvare_map.dw_ek_Leverandoervare, -1) AS dw_ek_Leverandoervare,
        COALESCE(ajourfoert_map.dw_ek_ILSBruger, -1) AS dw_ek_ILSBruger_ajourfoert_af,
        src.dw_ek_Dato_modtagelse,
        src.dato_tid_modtagelse,
        src.dw_ek_Dato_udloeb,
        src.dato_tid_udloeb,
        src.dw_ek_Dato_ajourfoert,
        src.dato_tid_ajourfoert,
        src.modtaget_antal,
        src.lager_antal,
        src.ordrenummer,
        src.ordrelinje,
        src.dw_haendelsestidspunkt
    INTO #Varemodtagelse_Facts
    FROM [stg].[fct_Varemodtagelse_ils] src
    INNER JOIN [map].[Varemodtagelse] varemodtagelse_map
        ON varemodtagelse_map.clean_code_Varemodtagelse = src.clean_code_Varemodtagelse
    LEFT JOIN [map].[Lager] lager_map
        ON lager_map.clean_code_Lager = src.clean_code_Lager
    -- sgh/lgr are part of both keys: a receipt whose sgh/lgr differ from its order misses.
    LEFT JOIN [map].[Ordre] ordre_map
        ON ordre_map.clean_code_Ordre = src.clean_code_Ordre
    LEFT JOIN [map].[Ordrelinje] linje_map
        ON linje_map.clean_code_Ordrelinje = src.clean_code_Ordrelinje
    LEFT JOIN [map].[ILSLeverandoer] lev_map
        ON lev_map.clean_code_ILSLeverandoer = src.clean_code_ILSLeverandoer
    LEFT JOIN [map].[ILSVare] vare_map
        ON vare_map.clean_code_ILSVare = src.clean_code_ILSVare
    LEFT JOIN [map].[Leverandoervare] levvare_map
        ON levvare_map.clean_code_Leverandoervare = src.clean_code_Leverandoervare
    LEFT JOIN [map].[ILSBruger] ajourfoert_map
        ON ajourfoert_map.clean_code_ILSBruger = src.clean_code_ILSBruger_ajourfoert_af;

    CREATE UNIQUE CLUSTERED INDEX IX_Varemodtagelse_Facts_EK
    ON #Varemodtagelse_Facts(dw_ek_Varemodtagelse);
"""

UNMAPPED_SQL = """
    SELECT COUNT(*)
    FROM [stg].[fct_Varemodtagelse_ils] src
    LEFT JOIN [map].[Varemodtagelse] m
        ON m.clean_code_Varemodtagelse = src.clean_code_Varemodtagelse
    WHERE m.dw_ek_Varemodtagelse IS NULL;
"""

LEVERANDOERVARE_NOT_FOUND_SQL = """
    SELECT COUNT(*)
    FROM [stg].[fct_Varemodtagelse_ils] src
    LEFT JOIN [map].[Leverandoervare] m
        ON m.clean_code_Leverandoervare = src.clean_code_Leverandoervare
    WHERE src.clean_code_Leverandoervare IS NOT NULL
      AND m.dw_ek_Leverandoervare IS NULL;
"""

_WITHOUT_ORDER = "(ordrenummer IS NULL OR ordrenummer = '0')"
_WITH_ORDER_LINE = f"(NOT {_WITHOUT_ORDER} AND ordrelinje <> 0)"

BATCH_FK_STATS_SQL = (
    "SELECT COUNT(*), "
    + ", ".join(f"SUM(CASE WHEN {c} = -1 THEN 1 ELSE 0 END)" for c in _FK_MISSES)
    + f", SUM(CASE WHEN NOT {_WITHOUT_ORDER} AND dw_ek_Ordre = -1 THEN 1 ELSE 0 END)"
    + f", SUM(CASE WHEN {_WITH_ORDER_LINE} AND dw_ek_Ordrelinje = -1 THEN 1 ELSE 0 END)"
    + ", SUM(CASE WHEN dw_ek_Ordre <> -1 AND dw_ek_ILSLeverandoer = -1 THEN 1 ELSE 0 END)"
    + f", SUM(CASE WHEN {_WITHOUT_ORDER} THEN 1 ELSE 0 END)"
    + ", SUM(CASE WHEN dw_ek_Ordrelinje = -1 THEN 1 ELSE 0 END)"
    + ", SUM(CASE WHEN dw_ek_ILSLeverandoer = -1 THEN 1 ELSE 0 END)"
    + ", SUM(CASE WHEN dw_ek_Leverandoervare = -1 THEN 1 ELSE 0 END)"
    + " FROM #Varemodtagelse_Facts;"
)


def _merge_sql() -> str:
    src_cols = ", ".join(f"src.{c}" for c in FACT_COLUMNS)
    tgt_cols = ", ".join(f"tgt.{c}" for c in FACT_COLUMNS)
    update_set = "".join(f"        tgt.{c} = src.{c},\n" for c in FACT_COLUMNS)
    insert_cols = ", ".join(FACT_COLUMNS)

    return f"""
    MERGE INTO [fct].[Varemodtagelse] AS tgt
    USING #Varemodtagelse_Facts AS src
        ON tgt.dw_ek_Varemodtagelse = src.dw_ek_Varemodtagelse
    WHEN MATCHED AND EXISTS (
        SELECT {src_cols}
        EXCEPT
        SELECT {tgt_cols}
    ) THEN UPDATE SET
{update_set}        tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
    WHEN NOT MATCHED THEN INSERT (
        dw_ek_Varemodtagelse, {insert_cols},
        dw_timestamp_insert, dw_timestamp_update
    ) VALUES (
        src.dw_ek_Varemodtagelse, {src_cols},
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    );
"""


def _insert_sql() -> str:
    cols = ", ".join(FACT_COLUMNS)
    src_cols = ", ".join(f"src.{c}" for c in FACT_COLUMNS)
    return f"""
    INSERT INTO [fct].[Varemodtagelse] WITH (TABLOCK) (
        dw_ek_Varemodtagelse, {cols},
        dw_timestamp_insert, dw_timestamp_update
    )
    SELECT
        src.dw_ek_Varemodtagelse, {src_cols},
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    FROM #Varemodtagelse_Facts src;
"""


MERGE_SQL = _merge_sql()
INSERT_SQL = _insert_sql()


@asset(
    group_name="erp_fact",
    compute_kind="mssql",
    deps=[
        AssetKey(["staging_infra_erp"]),
        AssetKey(["erp", "stg_fct_Varemodtagelse_ils"]),
        "map_Varemodtagelse",
        "map_Lager",
        "map_Ordre",
        "map_Ordrelinje",
        "map_ILSLeverandoer",
        "map_ILSVare",
        "map_Leverandoervare",
        "map_ILSBruger",
    ],
    tags={
        "domain": "erp",
        "layer": "facts",
        "module": "datawarehouse",
        "grain": "receipt_line",
    },
    description=(
        "ILS goods receipts at receipt-line grain - reads precomputed staging columns "
        "and looks up DW_EK from maps via CleanCodes"
    ),
)
def fct_Varemodtagelse(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Map lookups + MERGE into fct.Varemodtagelse. All conversions done in staging."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "fct", "Varemodtagelse", dagster_run_id=context.run_id, mode=config.mode
    )

    rows_affected = 0
    batch: tuple[int, ...] = (0,) * (len(_FK_MISSES) + 8)
    leverandoervare_not_found = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(UNMAPPED_SQL)
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    raise ValueError(
                        f"fct_Varemodtagelse: {unmapped_rows} staging rows have no match in "
                        "map.Varemodtagelse. Ensure map_Varemodtagelse runs before "
                        "fct_Varemodtagelse."
                    )

                check_ilsbruger_mapped(
                    cursor,
                    "fct_Varemodtagelse",
                    "[stg].[fct_Varemodtagelse_ils]",
                    ("clean_code_ILSBruger_ajourfoert_af",),
                )

                cursor.execute(RESOLVE_SQL)
                cursor.execute(BATCH_FK_STATS_SQL)
                batch = tuple(v or 0 for v in cursor.fetchone())
                cursor.execute(LEVERANDOERVARE_NOT_FOUND_SQL)
                leverandoervare_not_found = cursor.fetchone()[0]

                # On an empty target a bulk INSERT WITH (TABLOCK) can be minimally
                # logged; MERGE is always fully logged. Facts carry no -1 sentinel.
                cursor.execute(
                    "SELECT CASE WHEN EXISTS (SELECT 1 FROM [fct].[Varemodtagelse]) "
                    "THEN 1 ELSE 0 END"
                )
                if cursor.fetchone()[0]:
                    cursor.execute(MERGE_SQL)
                else:
                    context.log.info("Target empty - bulk INSERT WITH (TABLOCK)")
                    cursor.execute(INSERT_SQL)
                rows_affected = cursor.rowcount
                conn.commit()

                cursor.execute("DROP TABLE IF EXISTS #Varemodtagelse_Facts;")
                cursor.execute("UPDATE STATISTICS [fct].[Varemodtagelse];")
                conn.commit()
            finally:
                cursor.close()

        misses = dict(zip(_FK_MISSES, batch[1 : len(_FK_MISSES) + 1], strict=True))
        (
            ordre_not_found,
            ordrelinje_not_found,
            leverandoer_not_found,
            without_ordre,
            without_ordrelinje,
            without_leverandoer,
            without_leverandoervare,
        ) = batch[-7:]
        context.log.info(
            f"fct.Varemodtagelse: {rows_affected} merged from {batch[0]} staged lines; "
            f"{without_ordre} without an order number, {without_ordrelinje} with "
            f"dw_ek_Ordrelinje = -1, {without_leverandoer} with dw_ek_ILSLeverandoer = -1, "
            f"{without_leverandoervare} with dw_ek_Leverandoervare = -1"
        )
        for column, count in misses.items():
            if count:
                context.log.warning(
                    f"fct.Varemodtagelse: {count} of {batch[0]} lines have {column} = -1"
                )
        if ordre_not_found:
            context.log.warning(
                f"fct.Varemodtagelse: {ordre_not_found} of {batch[0]} lines name an order that "
                "map.Ordre does not hold for their sygehus and lager (dw_ek_Ordre = -1)"
            )
        if ordrelinje_not_found:
            context.log.warning(
                f"fct.Varemodtagelse: {ordrelinje_not_found} of {batch[0]} lines name an order "
                "line that map.Ordrelinje does not hold for their sygehus and lager "
                "(dw_ek_Ordrelinje = -1)"
            )
        if leverandoer_not_found:
            context.log.warning(
                f"fct.Varemodtagelse: {leverandoer_not_found} of {batch[0]} lines have an order "
                "whose supplier map.ILSLeverandoer does not hold (dw_ek_ILSLeverandoer = -1)"
            )
        if leverandoervare_not_found:
            context.log.warning(
                f"fct.Varemodtagelse: {leverandoervare_not_found} of {batch[0]} lines name a "
                "supplier item (CVR + lvnr##1) that map.Leverandoervare does not hold "
                "(dw_ek_Leverandoervare = -1)"
            )

        logged_checkpoint = None
        if config.should_advance_checkpoint:
            dfm.set_checkpoint("fct", "Varemodtagelse", mode=config.mode)
            logged_checkpoint = dfm.get_checkpoint("fct", "Varemodtagelse")
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=logged_checkpoint, rows_affected=rows_affected
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "fct.Varemodtagelse",
            "rows_affected": rows_affected,
            "staged_lines": batch[0],
            **{f"missing_{c.removeprefix('dw_ek_').lower()}_fk": n for c, n in misses.items()},
            "ordre_not_found_fk": ordre_not_found,
            "ordrelinje_not_found_fk": ordrelinje_not_found,
            "ilsleverandoer_not_found_fk": leverandoer_not_found,
            "leverandoervare_not_found_fk": leverandoervare_not_found,
            "without_ordrenummer": without_ordre,
            "missing_ordrelinje_fk": without_ordrelinje,
            "missing_ilsleverandoer_fk": without_leverandoer,
            "missing_leverandoervare_fk": without_leverandoervare,
            "grain": "clean_code_Varemodtagelse (prrowid)",
            "staging_source": "stg.fct_Varemodtagelse_ils (Layer 1)",
            "mode": config.mode,
        }
    )
