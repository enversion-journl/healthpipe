# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Fact Update: Ordrelinje

Accumulating snapshot of the ILS order lines (dbo.ordvare): one row per line
(sgh, lgr, ordre, linie) with what has been ordered, delivered and invoiced on
it so far, its unit price and its status flags. Each run updates the row in
place as the line progresses; bestilt_ikke_leveret_antal holds the ordered but
not yet delivered quantity of a line that is not closed for delivery.

dw_ek_Ordrelinje is the PK, resolved from map.Ordrelinje; a staging row without
a map entry raises. dw_ek_Ordre is an FK to dim.Ordre/fct.Ordre on
ORDRE_{sgh}_{lgr}_{ordre}, built from the line's own sgh/lgr: a line whose
sgh/lgr differ from its order header resolves to -1 with a warning. Freight and
fee stay on fct.Ordre — on the lines they would be counted once per line. The
line's creator and last-updating user, with the date of the update, are roles of the
line and sit here.

Reads stg.fct_Ordrelinje_ils, which holds the precomputed date keys, typed
measures and CleanCodes; this asset only resolves CleanCodes to DW_EKs and MERGEs.

A user is -1 only when staging gave it no CleanCode (blank, over 6 characters or a
list); any other unmatched value points at a derived user. A user CleanCode that
map.ILSBruger does not hold raises (check_ilsbruger_mapped): the map is
insert-only, so a full_load can stage a user that map_ILSBruger has not minted
yet. A delta run resolves only the lines it restages, so a line whose user appears
in ILS later is resolved on its next change or by a full_load.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.ilsbruger_map_guard import check_ilsbruger_mapped
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

# Everything the MERGE writes apart from the key.
FACT_COLUMNS: tuple[str, ...] = (
    "clean_code_Ordrelinje",
    "bk_prrowid",
    "dw_ek_Ordre",
    "dw_ek_ILSVare",
    "dw_ek_Lager",
    "dw_ek_Rekvirent",
    "dw_ek_Leverandoervare",
    "dw_ek_Aftale",
    "dw_ek_ILSLeverandoer",
    "dw_ek_ILSBruger_oprettet_af",
    "dw_ek_ILSBruger_ajourfoert_af",
    "dw_ek_Dato_ordre",
    "dato_tid_ordre",
    "dw_ek_Dato_oensket_levering",
    "dato_tid_oensket_levering",
    "dw_ek_Dato_oprettet",
    "dato_tid_oprettet",
    "dw_ek_Dato_ajourfoert",
    "dato_tid_ajourfoert",
    "bestilt_antal",
    "leveret_antal",
    "faktureret_antal",
    "bestilt_ikke_leveret_antal",
    "pris_pr_basisenhed",
    "er_slutleveret",
    "er_slutfaktureret",
    "er_haster",
    "priskontrol",
    "aftale_nummer",
    "dw_haendelsestidspunkt",
)

RESOLVE_SQL = """
    DROP TABLE IF EXISTS #Ordrelinje_Facts;

    SELECT
        linje_map.dw_ek_Ordrelinje,
        src.clean_code_Ordrelinje,
        src.bk_prrowid,
        COALESCE(ordre_map.dw_ek_Ordre, -1) AS dw_ek_Ordre,
        COALESCE(ilsvare_map.dw_ek_ILSVare, -1) AS dw_ek_ILSVare,
        COALESCE(lager_map.dw_ek_Lager, -1) AS dw_ek_Lager,
        COALESCE(rekvirent_map.dw_ek_Rekvirent, -1) AS dw_ek_Rekvirent,
        COALESCE(levvare_map.dw_ek_Leverandoervare, -1) AS dw_ek_Leverandoervare,
        COALESCE(aftale_map.dw_ek_Aftale, -1) AS dw_ek_Aftale,
        COALESCE(lev_map.dw_ek_ILSLeverandoer, -1) AS dw_ek_ILSLeverandoer,
        COALESCE(oprettet_map.dw_ek_ILSBruger, -1) AS dw_ek_ILSBruger_oprettet_af,
        COALESCE(ajourfoert_map.dw_ek_ILSBruger, -1) AS dw_ek_ILSBruger_ajourfoert_af,
        src.dw_ek_Dato_ordre,
        src.dato_tid_ordre,
        src.dw_ek_Dato_oensket_levering,
        src.dato_tid_oensket_levering,
        src.dw_ek_Dato_oprettet,
        src.dato_tid_oprettet,
        src.dw_ek_Dato_ajourfoert,
        src.dato_tid_ajourfoert,
        src.bestilt_antal,
        src.leveret_antal,
        src.faktureret_antal,
        src.bestilt_ikke_leveret_antal,
        src.pris_pr_basisenhed,
        src.er_slutleveret,
        src.er_slutfaktureret,
        src.er_haster,
        src.priskontrol,
        src.aftale_nummer,
        src.dw_haendelsestidspunkt
    INTO #Ordrelinje_Facts
    FROM [stg].[fct_Ordrelinje_ils] src
    -- PK
    INNER JOIN [map].[Ordrelinje] linje_map
        ON linje_map.clean_code_Ordrelinje = src.clean_code_Ordrelinje
    -- ORDRE_{sgh}_{lgr}_{ordre} from the line's own sgh/lgr
    LEFT JOIN [map].[Ordre] ordre_map
        ON ordre_map.clean_code_Ordre = src.clean_code_Ordre
    -- ILSVARE_{vnr}
    LEFT JOIN [map].[ILSVare] ilsvare_map
        ON ilsvare_map.clean_code_ILSVare = src.clean_code_ILSVare
    -- SGH_{sgh}_LGR_{lgr}, or SGH_{sgh} when lgr is not stated
    LEFT JOIN [map].[Lager] lager_map
        ON lager_map.clean_code_Lager = src.clean_code_Lager
    -- SGH_{sgh_rnr, else sgh}_RNR_{rnr}, or the hospital alone when rnr is not stated
    LEFT JOIN [map].[Rekvirent] rekvirent_map
        ON rekvirent_map.clean_code_Rekvirent = src.clean_code_Rekvirent
    -- {CVR CleanCode of the header's supplier}_LEVVARE_{lvnr}
    LEFT JOIN [map].[Leverandoervare] levvare_map
        ON levvare_map.clean_code_Leverandoervare = src.clean_code_Leverandoervare
    -- AFTALE_{header lnr}_{aftale}
    LEFT JOIN [map].[Aftale] aftale_map
        ON aftale_map.clean_code_Aftale = src.clean_code_Aftale
    -- ILSLEV_{header lnr}
    LEFT JOIN [map].[ILSLeverandoer] lev_map
        ON lev_map.clean_code_ILSLeverandoer = src.clean_code_ILSLeverandoer
    -- ILSBRUGER_{initials}: the user ordvare.oprini names, or a derived user
    LEFT JOIN [map].[ILSBruger] oprettet_map
        ON oprettet_map.clean_code_ILSBruger = src.clean_code_ILSBruger_oprettet_af
    -- ILSBRUGER_{initials}: the user ordvare.bruger names, or a derived user
    LEFT JOIN [map].[ILSBruger] ajourfoert_map
        ON ajourfoert_map.clean_code_ILSBruger = src.clean_code_ILSBruger_ajourfoert_af;

    CREATE UNIQUE CLUSTERED INDEX IX_Ordrelinje_Facts_EK
    ON #Ordrelinje_Facts(dw_ek_Ordrelinje);
"""

BATCH_ORDRE_MISSING_SQL = "SELECT COUNT(*) FROM #Ordrelinje_Facts WHERE dw_ek_Ordre = -1;"

UNMAPPED_SQL = """
    SELECT COUNT(*)
    FROM [stg].[fct_Ordrelinje_ils] src
    LEFT JOIN [map].[Ordrelinje] m
        ON m.clean_code_Ordrelinje = src.clean_code_Ordrelinje
    WHERE m.dw_ek_Ordrelinje IS NULL;
"""


def _merge_sql() -> str:
    src_cols = ", ".join(f"src.{c}" for c in FACT_COLUMNS)
    tgt_cols = ", ".join(f"tgt.{c}" for c in FACT_COLUMNS)
    update_set = "".join(f"        tgt.{c} = src.{c},\n" for c in FACT_COLUMNS)
    insert_cols = ", ".join(FACT_COLUMNS)

    return f"""
    MERGE INTO [fct].[Ordrelinje] AS tgt
    USING #Ordrelinje_Facts AS src
        ON tgt.dw_ek_Ordrelinje = src.dw_ek_Ordrelinje
    WHEN MATCHED AND EXISTS (
        SELECT {src_cols}
        EXCEPT
        SELECT {tgt_cols}
    ) THEN UPDATE SET
{update_set}        tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
    WHEN NOT MATCHED THEN INSERT (
        dw_ek_Ordrelinje, {insert_cols},
        dw_timestamp_insert, dw_timestamp_update
    ) VALUES (
        src.dw_ek_Ordrelinje, {src_cols},
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    );
"""


def _insert_sql() -> str:
    cols = ", ".join(FACT_COLUMNS)
    src_cols = ", ".join(f"src.{c}" for c in FACT_COLUMNS)
    return f"""
    INSERT INTO [fct].[Ordrelinje] WITH (TABLOCK) (
        dw_ek_Ordrelinje, {cols},
        dw_timestamp_insert, dw_timestamp_update
    )
    SELECT
        src.dw_ek_Ordrelinje, {src_cols},
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    FROM #Ordrelinje_Facts src;
"""


MERGE_SQL = _merge_sql()
INSERT_SQL = _insert_sql()

# (label, FK column) for the -1 diagnostics, in FK_STATS_SQL order.
FK_STAT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("ordre", "dw_ek_Ordre"),
    ("ilsvare", "dw_ek_ILSVare"),
    ("lager", "dw_ek_Lager"),
    ("rekvirent", "dw_ek_Rekvirent"),
    ("leverandoervare", "dw_ek_Leverandoervare"),
    ("aftale", "dw_ek_Aftale"),
    ("ilsleverandoer", "dw_ek_ILSLeverandoer"),
    ("ilsbruger_oprettet_af", "dw_ek_ILSBruger_oprettet_af"),
    ("ilsbruger_ajourfoert_af", "dw_ek_ILSBruger_ajourfoert_af"),
    ("dato_ordre", "dw_ek_Dato_ordre"),
    ("dato_oensket_levering", "dw_ek_Dato_oensket_levering"),
    ("dato_oprettet", "dw_ek_Dato_oprettet"),
)

FK_STATS_SQL = (
    "    SELECT\n        COUNT(*),\n"
    + ",\n".join(
        f"        SUM(CASE WHEN {col} = -1 THEN 1 ELSE 0 END)" for _, col in FK_STAT_COLUMNS
    )
    + "\n    FROM [fct].[Ordrelinje];\n"
)


@asset(
    group_name="erp_fact",
    compute_kind="mssql",
    deps=[
        AssetKey(["staging_infra_erp"]),
        AssetKey(["erp", "stg_fct_Ordrelinje_ils"]),
        "map_Ordrelinje",
        "map_Ordre",
        "map_ILSVare",
        "map_Lager",
        "map_Rekvirent",
        "map_Leverandoervare",
        "map_Aftale",
        "map_ILSLeverandoer",
        "map_ILSBruger",
    ],
    tags={
        "domain": "erp",
        "layer": "facts",
        "module": "datawarehouse",
        "grain": "order_line",
    },
    description=(
        "Line-grain fact for ILS orders (ordered, delivered, invoiced quantities, "
        "unit price, flags, creator, updating user) - reads precomputed staging columns "
        "and looks up DW_EK from maps via CleanCodes"
    ),
)
def fct_Ordrelinje(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Map lookups + MERGE into fct.Ordrelinje. All conversions done in staging."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "fct", "Ordrelinje", dagster_run_id=context.run_id, mode=config.mode
    )

    rows_affected = 0
    batch_ordre_missing = 0
    diag: tuple[int, ...] = (0,) * (1 + len(FK_STAT_COLUMNS))

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(UNMAPPED_SQL)
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    raise ValueError(
                        f"fct_Ordrelinje: {unmapped_rows} staging rows have no match in "
                        "map.Ordrelinje. Ensure map_Ordrelinje runs before fct_Ordrelinje."
                    )

                check_ilsbruger_mapped(
                    cursor,
                    "fct_Ordrelinje",
                    "[stg].[fct_Ordrelinje_ils]",
                    ("clean_code_ILSBruger_oprettet_af", "clean_code_ILSBruger_ajourfoert_af"),
                )

                cursor.execute(RESOLVE_SQL)
                cursor.execute(BATCH_ORDRE_MISSING_SQL)
                batch_ordre_missing = cursor.fetchone()[0]

                # On an empty target a bulk INSERT WITH (TABLOCK) can be minimally
                # logged; MERGE is always fully logged. Facts carry no -1 sentinel.
                cursor.execute(
                    "SELECT CASE WHEN EXISTS (SELECT 1 FROM [fct].[Ordrelinje]) THEN 1 ELSE 0 END"
                )
                if cursor.fetchone()[0]:
                    cursor.execute(MERGE_SQL)
                else:
                    context.log.info("Target empty - bulk INSERT WITH (TABLOCK)")
                    cursor.execute(INSERT_SQL)
                rows_affected = cursor.rowcount
                conn.commit()

                cursor.execute("DROP TABLE IF EXISTS #Ordrelinje_Facts;")
                cursor.execute("UPDATE STATISTICS [fct].[Ordrelinje];")
                conn.commit()

                cursor.execute(FK_STATS_SQL)
                diag = tuple(v or 0 for v in cursor.fetchone())
            finally:
                cursor.close()

        missing = {label: diag[i + 1] for i, (label, _) in enumerate(FK_STAT_COLUMNS)}
        context.log.info(
            f"fct.Ordrelinje: {rows_affected} merged, {diag[0]} total "
            f"(-1 keys: {', '.join(f'{k}={v}' for k, v in missing.items())})"
        )
        if batch_ordre_missing > 0:
            context.log.warning(
                f"{batch_ordre_missing} order lines in this run have no order in map.Ordre "
                "on their own (sgh, lgr, ordre) - dw_ek_Ordre = -1"
            )

        logged_checkpoint = None
        if config.should_advance_checkpoint:
            dfm.set_checkpoint("fct", "Ordrelinje", mode=config.mode)
            logged_checkpoint = dfm.get_checkpoint("fct", "Ordrelinje")
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=logged_checkpoint, rows_affected=rows_affected
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "fct.Ordrelinje",
            "rows_affected": rows_affected,
            "total_rows": diag[0],
            "batch_missing_ordre_fk": batch_ordre_missing,
            **{f"missing_{label}_fk": diag[i + 1] for i, (label, _) in enumerate(FK_STAT_COLUMNS)},
            "grain": "clean_code_Ordrelinje (sgh, lgr, ordre, linie)",
            "staging_source": "stg.fct_Ordrelinje_ils (Layer 1)",
            "mode": config.mode,
        }
    )
