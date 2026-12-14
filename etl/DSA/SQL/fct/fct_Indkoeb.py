# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Fact Update: Indkoeb

Posted ILS purchases (dbo.indkob): one row per invoice line. Reads
stg.fct_Indkoeb_ils, which holds the precomputed date keys and typed amounts;
this asset only resolves CleanCodes to DW_EKs and MERGEs.

A dimension miss becomes -1 and is logged as a warning for the run's lines. For
the agreement, a line without an agreement number is counted apart from one
whose agreement is not found for its supplier; only the latter warns. The
approval (approving user and approval date) is mostly empty in ILS, so its -1
counts are logged without a warning. A user is -1 only when staging gave it no
CleanCode (blank, over 6 characters or a list); any other unmatched value points at
a derived user. A user CleanCode that map.ILSBruger does not hold raises
(check_ilsbruger_mapped): the map is insert-only, so a full_load can stage a user
that map_ILSBruger has not minted yet.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.ilsbruger_map_guard import check_ilsbruger_mapped
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

# Everything the MERGE writes apart from the key.
FACT_COLUMNS: tuple[str, ...] = (
    "clean_code_Indkoeb",
    "bk_prrowid",
    "dw_ek_ILSVare",
    "dw_ek_Lager",
    "dw_ek_Rekvirent",
    "dw_ek_ILSLeverandoer",
    "dw_ek_Aftale",
    "dw_ek_Ordre",
    "dw_ek_ILSBruger_ajourfoert_af",
    "dw_ek_ILSBruger_godkendt_af",
    "dw_ek_Dato_modtagelse",
    "dato_tid_modtagelse",
    "dw_ek_Dato_faktura",
    "dato_tid_faktura",
    "dw_ek_Dato_bogfoering",
    "dato_tid_bogfoering",
    "dw_ek_Dato_godkendelse",
    "dato_tid_godkendelse",
    "dw_ek_Dato_ajourfoert",
    "dato_tid_ajourfoert",
    "faktureret_antal",
    "faktureret_beloeb",
    "faktureret_beloeb_modificeret",
    "varerabat",
    "ordrenummer",
    "fakturanummer",
    "ordrelinje",
    "aftale_nummer",
    "godkendelsesstatus",
    "dw_haendelsestidspunkt",
)

# FK column -> -1 count position in BATCH_FK_STATS_SQL (after the row count).
_FK_MISSES: tuple[str, ...] = (
    "dw_ek_ILSVare",
    "dw_ek_Lager",
    "dw_ek_Rekvirent",
    "dw_ek_ILSLeverandoer",
    "dw_ek_Ordre",
    "dw_ek_ILSBruger_ajourfoert_af",
    "dw_ek_Dato_modtagelse",
    "dw_ek_Dato_faktura",
    "dw_ek_Dato_bogfoering",
    "dw_ek_Dato_ajourfoert",
)

RESOLVE_SQL = """
    DROP TABLE IF EXISTS #Indkoeb_Facts;

    SELECT
        indkoeb_map.dw_ek_Indkoeb,
        src.clean_code_Indkoeb,
        src.bk_prrowid,
        COALESCE(vare_map.dw_ek_ILSVare, -1) AS dw_ek_ILSVare,
        COALESCE(lager_map.dw_ek_Lager, -1) AS dw_ek_Lager,
        COALESCE(rekvirent_map.dw_ek_Rekvirent, -1) AS dw_ek_Rekvirent,
        COALESCE(lev_map.dw_ek_ILSLeverandoer, -1) AS dw_ek_ILSLeverandoer,
        COALESCE(aftale_map.dw_ek_Aftale, -1) AS dw_ek_Aftale,
        COALESCE(ordre_map.dw_ek_Ordre, -1) AS dw_ek_Ordre,
        COALESCE(ajourfoert_map.dw_ek_ILSBruger, -1) AS dw_ek_ILSBruger_ajourfoert_af,
        COALESCE(godkendt_map.dw_ek_ILSBruger, -1) AS dw_ek_ILSBruger_godkendt_af,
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
    INTO #Indkoeb_Facts
    FROM [stg].[fct_Indkoeb_ils] src
    INNER JOIN [map].[Indkoeb] indkoeb_map
        ON indkoeb_map.clean_code_Indkoeb = src.clean_code_Indkoeb
    LEFT JOIN [map].[ILSVare] vare_map
        ON vare_map.clean_code_ILSVare = src.clean_code_ILSVare
    LEFT JOIN [map].[Lager] lager_map
        ON lager_map.clean_code_Lager = src.clean_code_Lager
    LEFT JOIN [map].[Rekvirent] rekvirent_map
        ON rekvirent_map.clean_code_Rekvirent = src.clean_code_Rekvirent
    LEFT JOIN [map].[ILSLeverandoer] lev_map
        ON lev_map.clean_code_ILSLeverandoer = src.clean_code_ILSLeverandoer
    LEFT JOIN [map].[Aftale] aftale_map
        ON aftale_map.clean_code_Aftale = src.clean_code_Aftale
    -- sgh/lgr are part of the key: a line whose sgh/lgr differ from its order header misses.
    LEFT JOIN [map].[Ordre] ordre_map
        ON ordre_map.clean_code_Ordre = src.clean_code_Ordre
    LEFT JOIN [map].[ILSBruger] ajourfoert_map
        ON ajourfoert_map.clean_code_ILSBruger = src.clean_code_ILSBruger_ajourfoert_af
    LEFT JOIN [map].[ILSBruger] godkendt_map
        ON godkendt_map.clean_code_ILSBruger = src.clean_code_ILSBruger_godkendt_af;

    CREATE UNIQUE CLUSTERED INDEX IX_Indkoeb_Facts_EK
    ON #Indkoeb_Facts(dw_ek_Indkoeb);
"""

UNMAPPED_SQL = """
    SELECT COUNT(*)
    FROM [stg].[fct_Indkoeb_ils] src
    LEFT JOIN [map].[Indkoeb] m
        ON m.clean_code_Indkoeb = src.clean_code_Indkoeb
    WHERE m.dw_ek_Indkoeb IS NULL;
"""

BATCH_FK_STATS_SQL = (
    "SELECT COUNT(*), "
    + ", ".join(f"SUM(CASE WHEN {c} = -1 THEN 1 ELSE 0 END)" for c in _FK_MISSES)
    + ", SUM(CASE WHEN dw_ek_ILSBruger_godkendt_af = -1 THEN 1 ELSE 0 END)"
    + ", SUM(CASE WHEN dw_ek_Dato_godkendelse = -1 THEN 1 ELSE 0 END)"
    + ", SUM(CASE WHEN aftale_nummer IS NULL THEN 1 ELSE 0 END)"
    + ", SUM(CASE WHEN aftale_nummer IS NOT NULL AND dw_ek_Aftale = -1 THEN 1 ELSE 0 END)"
    + " FROM #Indkoeb_Facts;"
)


def _merge_sql() -> str:
    src_cols = ", ".join(f"src.{c}" for c in FACT_COLUMNS)
    tgt_cols = ", ".join(f"tgt.{c}" for c in FACT_COLUMNS)
    update_set = "".join(f"        tgt.{c} = src.{c},\n" for c in FACT_COLUMNS)
    insert_cols = ", ".join(FACT_COLUMNS)

    return f"""
    MERGE INTO [fct].[Indkoeb] AS tgt
    USING #Indkoeb_Facts AS src
        ON tgt.dw_ek_Indkoeb = src.dw_ek_Indkoeb
    WHEN MATCHED AND EXISTS (
        SELECT {src_cols}
        EXCEPT
        SELECT {tgt_cols}
    ) THEN UPDATE SET
{update_set}        tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
    WHEN NOT MATCHED THEN INSERT (
        dw_ek_Indkoeb, {insert_cols},
        dw_timestamp_insert, dw_timestamp_update
    ) VALUES (
        src.dw_ek_Indkoeb, {src_cols},
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    );
"""


def _insert_sql() -> str:
    cols = ", ".join(FACT_COLUMNS)
    src_cols = ", ".join(f"src.{c}" for c in FACT_COLUMNS)
    return f"""
    INSERT INTO [fct].[Indkoeb] WITH (TABLOCK) (
        dw_ek_Indkoeb, {cols},
        dw_timestamp_insert, dw_timestamp_update
    )
    SELECT
        src.dw_ek_Indkoeb, {src_cols},
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    FROM #Indkoeb_Facts src;
"""


MERGE_SQL = _merge_sql()
INSERT_SQL = _insert_sql()


@asset(
    group_name="erp_fact",
    compute_kind="mssql",
    deps=[
        AssetKey(["staging_infra_erp"]),
        AssetKey(["erp", "stg_fct_Indkoeb_ils"]),
        "map_Indkoeb",
        "map_ILSVare",
        "map_Lager",
        "map_Rekvirent",
        "map_ILSLeverandoer",
        "map_Aftale",
        "map_Ordre",
        "map_ILSBruger",
    ],
    tags={
        "domain": "erp",
        "layer": "facts",
        "module": "datawarehouse",
        "grain": "invoice_line",
    },
    description=(
        "Posted ILS purchases at invoice-line grain - reads precomputed staging "
        "columns and looks up DW_EK from maps via CleanCodes"
    ),
)
def fct_Indkoeb(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Map lookups + MERGE into fct.Indkoeb. All conversions done in staging."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run("fct", "Indkoeb", dagster_run_id=context.run_id, mode=config.mode)

    rows_affected = 0
    batch: tuple[int, ...] = (0,) * (len(_FK_MISSES) + 5)

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(UNMAPPED_SQL)
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    raise ValueError(
                        f"fct_Indkoeb: {unmapped_rows} staging rows have no match in "
                        "map.Indkoeb. Ensure map_Indkoeb runs before fct_Indkoeb."
                    )

                check_ilsbruger_mapped(
                    cursor,
                    "fct_Indkoeb",
                    "[stg].[fct_Indkoeb_ils]",
                    ("clean_code_ILSBruger_ajourfoert_af", "clean_code_ILSBruger_godkendt_af"),
                )

                cursor.execute(RESOLVE_SQL)
                cursor.execute(BATCH_FK_STATS_SQL)
                batch = tuple(v or 0 for v in cursor.fetchone())

                # On an empty target a bulk INSERT WITH (TABLOCK) can be minimally
                # logged; MERGE is always fully logged. Facts carry no -1 sentinel.
                cursor.execute(
                    "SELECT CASE WHEN EXISTS (SELECT 1 FROM [fct].[Indkoeb]) THEN 1 ELSE 0 END"
                )
                if cursor.fetchone()[0]:
                    cursor.execute(MERGE_SQL)
                else:
                    context.log.info("Target empty - bulk INSERT WITH (TABLOCK)")
                    cursor.execute(INSERT_SQL)
                rows_affected = cursor.rowcount
                conn.commit()

                cursor.execute("DROP TABLE IF EXISTS #Indkoeb_Facts;")
                cursor.execute("UPDATE STATISTICS [fct].[Indkoeb];")
                conn.commit()
            finally:
                cursor.close()

        misses = dict(zip(_FK_MISSES, batch[1 : len(_FK_MISSES) + 1], strict=True))
        without_godkendt_af, without_godkendelse, without_aftale, aftale_not_found = batch[
            len(_FK_MISSES) + 1 :
        ]
        context.log.info(
            f"fct.Indkoeb: {rows_affected} merged from {batch[0]} staged lines; "
            f"{without_aftale} without an agreement number, "
            f"{without_godkendt_af} with no approving user (blank, over 6 characters "
            "or a list), "
            f"{without_godkendelse} without an approval date"
        )
        for column, count in misses.items():
            if count:
                context.log.warning(f"fct.Indkoeb: {count} of {batch[0]} lines have {column} = -1")
        if aftale_not_found:
            context.log.warning(
                f"fct.Indkoeb: {aftale_not_found} of {batch[0]} lines name an agreement "
                "that map.Aftale does not hold for their supplier (dw_ek_Aftale = -1)"
            )

        logged_checkpoint = None
        if config.should_advance_checkpoint:
            dfm.set_checkpoint("fct", "Indkoeb", mode=config.mode)
            logged_checkpoint = dfm.get_checkpoint("fct", "Indkoeb")
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=logged_checkpoint, rows_affected=rows_affected
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "fct.Indkoeb",
            "rows_affected": rows_affected,
            "staged_lines": batch[0],
            **{f"missing_{c.removeprefix('dw_ek_').lower()}_fk": n for c, n in misses.items()},
            "missing_ilsbruger_godkendt_af_fk": without_godkendt_af,
            "missing_dato_godkendelse_fk": without_godkendelse,
            "without_aftale_nummer": without_aftale,
            "aftale_not_found_fk": aftale_not_found,
            "grain": "clean_code_Indkoeb (prrowid)",
            "staging_source": "stg.fct_Indkoeb_ils (Layer 1)",
            "mode": config.mode,
        }
    )
