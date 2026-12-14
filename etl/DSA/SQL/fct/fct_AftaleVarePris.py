# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Fact Update: AftaleVarePris

Price versions — plus synthetic coverage rows for agreement lines that have
no price versions — per agreement line. Grain: bk_prrowid ('LAFTDPRIS_<prrowid>'
for real price versions, 'LAFTD_<prrowid>' for synthetic rows). The four
packaging-variant slots sit side by side as columns: pris/pakkestoerrelse 1-4
paired positionally with dw_ek_Leverandoervare_1-4.

Validity: dw_valid_from comes from the source (start_/startklk on price
versions; the line's own start on synthetic rows). dw_valid_to is LEAD-chained
per agreement line in staging — the source's slut only serves as fallback on a
line's last version — and synthetic rows are open-ended. dw_is_current is also
computed in staging (newest effective price version per line; synthetic rows
are always current). har_prisversion tells the two row kinds apart
(1 = real price version, 0 = synthetic coverage row).

Delete handling is a line-scoped pre-delete sweep: BEFORE the MERGE, every
live row belonging to a line represented in staging (#AftaleVarePris_Facts)
is marked deleted, whether or not the row itself reappears. The MERGE then
resurrects everything still present (WHEN MATCHED sets dw_is_deleted = 0).
One uniform mechanism covers disappearing price versions, synthetic-to-real
price version transitions, and any other disappearance within a line. The scope
is deliberately the LINE (bk_leverandoernummer, bk_aftale_nummer,
bk_ils_varenummer), never the agreement: sibling lines on the same agreement
are not necessarily restaged in the same run and must not be swept. This is
safe because staging always carries the FULL history for an affected line
(delta_join gates on the line keys, never on price-version/timestamp level) —
pinned by test_aftalevarepris_delta_contract.py. The arc layer itself never
deletes (detect_deletes=False on all ILS archives).
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

RESOLVE_SQL = """
DROP TABLE IF EXISTS #AftaleVarePris_Facts;

SELECT
    src.bk_prrowid,
    src.bk_leverandoernummer,
    src.bk_aftale_nummer,
    src.bk_ils_varenummer,
    src.clean_code_AftaleVarePris,
    src.har_prisversion,

    av_map.dw_ek_AftaleVarePris,
    COALESCE(aftale_map.dw_ek_Aftale, -1) AS dw_ek_Aftale,
    COALESCE(vare_map1.dw_ek_Leverandoervare, -1) AS dw_ek_Leverandoervare_1,
    COALESCE(vare_map2.dw_ek_Leverandoervare, -1) AS dw_ek_Leverandoervare_2,
    COALESCE(vare_map3.dw_ek_Leverandoervare, -1) AS dw_ek_Leverandoervare_3,
    COALESCE(vare_map4.dw_ek_Leverandoervare, -1) AS dw_ek_Leverandoervare_4,
    COALESCE(ilsvare_map.dw_ek_ILSVare, -1) AS dw_ek_ILSVare,
    COALESCE(lev_map.dw_ek_ILSLeverandoer, -1) AS dw_ek_ILSLeverandoer,

    src.pris1,
    src.pris2,
    src.pris3,
    src.pris4,
    src.pakkestoerrelse1,
    src.pakkestoerrelse2,
    src.pakkestoerrelse3,
    src.pakkestoerrelse4,
    src.momskode,
    src.dw_valid_from,
    src.dw_valid_to,
    src.dw_is_current,
    src.source_aktiv

INTO #AftaleVarePris_Facts
FROM [stg].[fct_AftaleVarePris_ils] src

INNER JOIN [map].[AftaleVarePris] av_map
    ON av_map.clean_code_AftaleVarePris = src.clean_code_AftaleVarePris

LEFT JOIN [map].[Aftale] aftale_map
    ON aftale_map.clean_code_Aftale = src.clean_code_Aftale

LEFT JOIN [map].[Leverandoervare] vare_map1
    ON vare_map1.clean_code_Leverandoervare = src.clean_code_Leverandoervare_1
   AND src.clean_code_Leverandoervare_1 IS NOT NULL
   AND src.clean_code_Leverandoervare_1 <> ''

LEFT JOIN [map].[Leverandoervare] vare_map2
    ON vare_map2.clean_code_Leverandoervare = src.clean_code_Leverandoervare_2
   AND src.clean_code_Leverandoervare_2 IS NOT NULL
   AND src.clean_code_Leverandoervare_2 <> ''

LEFT JOIN [map].[Leverandoervare] vare_map3
    ON vare_map3.clean_code_Leverandoervare = src.clean_code_Leverandoervare_3
   AND src.clean_code_Leverandoervare_3 IS NOT NULL
   AND src.clean_code_Leverandoervare_3 <> ''

LEFT JOIN [map].[Leverandoervare] vare_map4
    ON vare_map4.clean_code_Leverandoervare = src.clean_code_Leverandoervare_4
   AND src.clean_code_Leverandoervare_4 IS NOT NULL
   AND src.clean_code_Leverandoervare_4 <> ''

LEFT JOIN [map].[ILSVare] ilsvare_map
    ON ilsvare_map.clean_code_ILSVare = src.IlsVare_CleanCode

-- ILSLEV_{lnr}
LEFT JOIN [map].[ILSLeverandoer] lev_map
    ON lev_map.clean_code_ILSLeverandoer = src.clean_code_ILSLeverandoer;
"""

MERGE_SQL = f"""
MERGE [fct].[AftaleVarePris] AS tgt
USING #AftaleVarePris_Facts AS src
ON tgt.bk_prrowid = src.bk_prrowid

WHEN MATCHED THEN
    UPDATE SET
        tgt.dw_ek_AftaleVarePris = src.dw_ek_AftaleVarePris,
        tgt.dw_ek_Aftale = src.dw_ek_Aftale,
        tgt.dw_ek_Leverandoervare_1 = src.dw_ek_Leverandoervare_1,
        tgt.dw_ek_Leverandoervare_2 = src.dw_ek_Leverandoervare_2,
        tgt.dw_ek_Leverandoervare_3 = src.dw_ek_Leverandoervare_3,
        tgt.dw_ek_Leverandoervare_4 = src.dw_ek_Leverandoervare_4,
        tgt.dw_ek_ILSVare = src.dw_ek_ILSVare,
        tgt.dw_ek_ILSLeverandoer = src.dw_ek_ILSLeverandoer,
        tgt.clean_code_AftaleVarePris = src.clean_code_AftaleVarePris,
        tgt.bk_leverandoernummer = src.bk_leverandoernummer,
        tgt.bk_aftale_nummer = src.bk_aftale_nummer,
        tgt.bk_ils_varenummer = src.bk_ils_varenummer,
        tgt.pris1 = src.pris1,
        tgt.pris2 = src.pris2,
        tgt.pris3 = src.pris3,
        tgt.pris4 = src.pris4,
        tgt.pakkestoerrelse1 = src.pakkestoerrelse1,
        tgt.pakkestoerrelse2 = src.pakkestoerrelse2,
        tgt.pakkestoerrelse3 = src.pakkestoerrelse3,
        tgt.pakkestoerrelse4 = src.pakkestoerrelse4,
        tgt.momskode = src.momskode,
        tgt.har_prisversion = src.har_prisversion,
        tgt.dw_valid_from = src.dw_valid_from,
        tgt.dw_valid_to = src.dw_valid_to,
        tgt.dw_is_current = src.dw_is_current,
        tgt.source_aktiv = src.source_aktiv,
        tgt.dw_is_deleted = 0,
        tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}

WHEN NOT MATCHED BY TARGET THEN
    INSERT (
        dw_ek_AftaleVarePris, dw_ek_Aftale,
        dw_ek_Leverandoervare_1, dw_ek_Leverandoervare_2, dw_ek_Leverandoervare_3, dw_ek_Leverandoervare_4,
        dw_ek_ILSVare, dw_ek_ILSLeverandoer,
        clean_code_AftaleVarePris, bk_prrowid, bk_leverandoernummer, bk_aftale_nummer, bk_ils_varenummer,
        pris1, pris2, pris3, pris4,
        pakkestoerrelse1, pakkestoerrelse2, pakkestoerrelse3, pakkestoerrelse4,
        momskode, har_prisversion,
        dw_valid_from, dw_valid_to, dw_is_current, source_aktiv,
        dw_is_deleted, dw_timestamp_insert, dw_timestamp_update
    )
    VALUES (
        src.dw_ek_AftaleVarePris, src.dw_ek_Aftale,
        src.dw_ek_Leverandoervare_1, src.dw_ek_Leverandoervare_2, src.dw_ek_Leverandoervare_3, src.dw_ek_Leverandoervare_4,
        src.dw_ek_ILSVare, src.dw_ek_ILSLeverandoer,
        src.clean_code_AftaleVarePris, src.bk_prrowid, src.bk_leverandoernummer, src.bk_aftale_nummer, src.bk_ils_varenummer,
        src.pris1, src.pris2, src.pris3, src.pris4,
        src.pakkestoerrelse1, src.pakkestoerrelse2, src.pakkestoerrelse3, src.pakkestoerrelse4,
        src.momskode, src.har_prisversion,
        src.dw_valid_from, src.dw_valid_to, src.dw_is_current, src.source_aktiv,
        0,
        {WRITE_TIMESTAMP_UTC},
        {WRITE_TIMESTAMP_UTC}
    );
"""

# Line-scoped pre-delete sweep, run BEFORE the MERGE. Scope: the agreement
# lines (bk_leverandoernummer, bk_aftale_nummer, bk_ils_varenummer) that are
# represented in #AftaleVarePris_Facts — every live row for such a line is
# marked deleted, including rows whose bk_prrowid does not itself reappear in
# staging. The MERGE resurrects everything still present (WHEN MATCHED sets
# dw_is_deleted = 0), so the net result is correct for disappearing price
# versions, synthetic-to-real price version transitions, and any other
# disappearance within a line. The scope is deliberately the line,
# never the agreement: sibling lines are not necessarily restaged in the same
# run and must not be swept. Safe because staging always carries the FULL
# history for an affected line (delta_join gates on the line keys —
# contract-tested, load-bearing for this sweep). Swept-then-resurrected rows
# get two timestamp bumps in one run — accepted churn. The arc layer itself
# never deletes (detect_deletes=False on all ILS archives).
PRE_DELETE_SQL = f"""
UPDATE tgt
SET tgt.dw_is_deleted = 1,
    tgt.dw_is_current = 0,
    tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
FROM [fct].[AftaleVarePris] tgt
WHERE tgt.dw_is_deleted = 0
  AND EXISTS (
      SELECT 1 FROM #AftaleVarePris_Facts src
      WHERE src.bk_leverandoernummer = tgt.bk_leverandoernummer
        AND src.bk_aftale_nummer = tgt.bk_aftale_nummer
        AND src.bk_ils_varenummer = tgt.bk_ils_varenummer
  );
"""


@asset(
    group_name="erp_fact",
    compute_kind="mssql",
    deps=[
        AssetKey(["erp", "stg_fct_AftaleVarePris_ils"]),
        "map_AftaleVarePris",
        "map_Aftale",
        "map_Leverandoervare",
        "map_ILSVare",
        "map_ILSLeverandoer",
    ],
    tags={
        "domain": "erp",
        "layer": "facts",
        "module": "datawarehouse",
        "grain": "price_version_per_agreement_line",
    },
    description=(
        "Prisversioner (+ syntetiske daekningsraekker for prisloese linjer) pr. "
        "aftalelinje — slots som kolonner (dw_ek_Leverandoervare_1-4), kildeleveret "
        "historik fra ILS laftd/laftdpris, MERGE paa bk_prrowid med linje-skopet "
        "pre-delete-sweep FOER MERGE"
    ),
)
def fct_AftaleVarePris(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Map-opslag + MERGE ind i fct.AftaleVarePris. dw_is_current beregnes i staging."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "fct",
        "AftaleVarePris",
        dagster_run_id=context.run_id,
        mode=config.mode,
    )

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                context.log.info("Starting AftaleVarePris fact table load...")

                cursor.execute("SELECT COUNT(*) FROM [stg].[fct_AftaleVarePris_ils]")
                staging_count = cursor.fetchone()[0]
                context.log.info(f"Staging count: {staging_count}")

                # Fail-fast: alle staging CleanCodes skal findes i map.AftaleVarePris
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM [stg].[fct_AftaleVarePris_ils] src
                    LEFT JOIN [map].[AftaleVarePris] m
                        ON m.clean_code_AftaleVarePris = src.clean_code_AftaleVarePris
                    WHERE m.dw_ek_AftaleVarePris IS NULL
                """
                )
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    raise ValueError(
                        f"fct_AftaleVarePris: {unmapped_rows} staging rows have no match in "
                        "map.AftaleVarePris. Ensure map_AftaleVarePris runs before fct_AftaleVarePris."
                    )

                cursor.execute(RESOLVE_SQL)
                temp_count = cursor.rowcount
                context.log.info(f"Created temp table with {temp_count} rows")

                cursor.execute(
                    """
                    SELECT COUNT(*) - COUNT(DISTINCT bk_prrowid)
                    FROM #AftaleVarePris_Facts
                """
                )
                duplicate_source_rows = cursor.fetchone()[0]
                if duplicate_source_rows > 0:
                    raise ValueError(
                        "Duplicate grain violation in fct_AftaleVarePris: "
                        f"{duplicate_source_rows} duplicate bk_prrowid rows "
                        "in #AftaleVarePris_Facts."
                    )

                # Pre-delete-sweep FOER MERGE: linje-skopet, se
                # PRE_DELETE_SQL-kommentaren for begrundelsen.
                cursor.execute(PRE_DELETE_SQL)
                swept_rows = cursor.rowcount
                context.log.info(
                    f"Pre-delete-sweep: {swept_rows} raekker soft-deleted (linje-skopet, foer MERGE)"
                )

                cursor.execute(MERGE_SQL)
                rows_affected = cursor.rowcount

                conn.commit()

                cursor.execute(
                    """
                    SELECT
                        COUNT(*) AS total_facts,
                        SUM(CASE WHEN dw_ek_Aftale = -1 THEN 1 ELSE 0 END) AS missing_aftale_fk,
                        SUM(CASE WHEN dw_ek_Leverandoervare_1 = -1 THEN 1 ELSE 0 END) AS missing_vare_1_fk,
                        SUM(CASE WHEN dw_ek_ILSVare = -1 THEN 1 ELSE 0 END) AS missing_ilsvare_fk,
                        SUM(CASE WHEN dw_ek_ILSLeverandoer = -1 THEN 1 ELSE 0 END) AS missing_ilsleverandoer_fk,
                        SUM(CAST(dw_is_current AS INT)) AS current_rows
                    FROM [fct].[AftaleVarePris]
                    WHERE dw_is_deleted = 0
                """
                )
                diag = cursor.fetchone()

                context.log.info(
                    f"FK Matching: Total={diag[0]}, Missing Aftale={diag[1]}, "
                    f"Missing Vare slot 1={diag[2]}, Missing ILSVare={diag[3]}, "
                    f"Missing ILSLeverandoer={diag[4]}, dw_is_current={diag[5]}"
                )
                if diag[2] > 0:
                    context.log.warning(
                        f"{diag[2]} prisversioner uden Vare FK i slot 1 (lvnr1/CVR mangler i kilden — "
                        "forventet; slot 2-4 er ofte legitimt -1 og taelles ikke)"
                    )
                if diag[4] > 0:
                    context.log.warning(
                        f"{diag[4]} prisversioner har en leverandoer, som map.ILSLeverandoer "
                        "ikke kender (dw_ek_ILSLeverandoer = -1)"
                    )

                cursor.execute("DROP TABLE IF EXISTS #AftaleVarePris_Facts")
                cursor.execute("UPDATE STATISTICS [fct].[AftaleVarePris]")

                context.log.info(f"Fact table load complete: {rows_affected} merged")
            finally:
                cursor.close()

        logged_checkpoint = None
        if config.should_advance_checkpoint:
            dfm.set_checkpoint("fct", "AftaleVarePris", mode=config.mode)
            logged_checkpoint = dfm.get_checkpoint("fct", "AftaleVarePris")
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=logged_checkpoint, rows_affected=rows_affected
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "rows_affected": rows_affected,
            "swept_rows": swept_rows,
            "table": "fct.AftaleVarePris",
            "grain": "bk_prrowid (prisversion-eller-syntetisk-linje)",
            "staging_source": "stg.fct_AftaleVarePris_ils (Layer 1)",
            "dw_ek_lookups": "AftaleVarePris, Aftale, Leverandoervare_1-4, ILSVare, ILSLeverandoer",
            "missing_aftale_fk": diag[1],
            "missing_vare_1_fk": diag[2],
            "missing_ilsvare_fk": diag[3],
            "missing_ilsleverandoer_fk": diag[4],
            "is_current_rows": diag[5],
        }
    )
