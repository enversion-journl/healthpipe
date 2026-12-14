# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: Aftale from ILS (Dimension Layer)

One row per ILS agreement (clean_code_Aftale), read from the agreement headers in
arc.ils_lafth, so an agreement without item lines in laftd gets a row too. No
column comes from the item lines. Where the archive holds several header rows for one
agreement (arc.ils_lafth upserts on prrowid alone), the newest archive row wins. A
header without a supplier or agreement number gets no row; a warning counts them.
alle_maa_benytte er en korreleret EXISTS mod arc.ils_lafthsgh (lnr+aftale) —
denne stager det FULDE lafth-billede hver koersel (ingen checkpoint-filter), saa
flagget forbliver friskt uden eget delta-signal.

Kendt begraensning: arc.ils_lafthsgh er upsert-only (detect_deletes=False,
se DSI/mssql/archive/ils_archive_configs.py's _full_load_config). En raekke
der fjernes i ILS forsvinder derfor IKKE af sig selv fra arc — EXISTS'en
forbliver sand, og alle_maa_benytte forbliver 0 for ophaevet styring.
Kraever manuel arc-oprydning eller delete-detektion paa arkivet.

The user who last updated the agreement (lafth's user column) holds initials, and login
ids in older rows. It is resolved from arc.ils_zz_oper, not from dim.ILSBruger, on
initials, else on bruger_id, through the deduplicated ILSBRUGER_OPSLAG_CTES. A value that
neither matches stages the CleanCode of a derived user (dim_ILSBruger mints it from the
same value) when it is at most 6 characters and not a list; a longer value, a list or a
blank stages no CleanCode, so dim_Aftale resolves it to -1. The raw value is not carried.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.ils_aftale_clean_code import sql_clean_code_aftale
from DSA.SQL.common.ils_leverandoer_clean_code import sql_clean_code_ils_leverandoer
from DSA.SQL.staging.stg_dim_ILSBruger import (
    ILSBRUGER_OPSLAG_CTES,
    sql_clean_code_ilsbruger,
    sql_ilsbruger_vaerdi,
    sql_join_ilsbruger_initialrolle,
)

CLEAN_CODE_AFTALE_SQL = sql_clean_code_aftale("h.lnr", "h.aftale")
CLEAN_CODE_ILSLEVERANDOER_SQL = sql_clean_code_ils_leverandoer("lnr")
HAS_AFTALE_KEY_SQL = "h.lnr IS NOT NULL AND h.aftale IS NOT NULL AND LTRIM(RTRIM(h.aftale)) <> ''"

DROPPED_SQL = f"""
    SELECT COUNT(*)
    FROM [arc].[ils_lafth] h
    WHERE NOT ({HAS_AFTALE_KEY_SQL});
"""


@asset(
    key=AssetKey(["erp", "stg_dim_Aftale_ils"]),
    group_name="erp_staging",
    compute_kind="mssql",
    deps=[
        AssetKey(["arc_ils_lafth"]),
        AssetKey(["arc_ils_lafthsgh"]),
        AssetKey(["arc_ils_zz_oper"]),
    ],
    tags={
        "domain": "erp",
        "layer": "dim",
        "source": "ils",
        "entity": "aftale",
    },
    description=(
        "ILS agreements at aftale grain from the agreement headers (newest archive row per "
        "agreement), with the ILSBruger CleanCode of the last-updating user"
    ),
)
def stg_dim_Aftale_ils(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Create staging table for aftale dimension with one row per aftale."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "stg",
        "dim_Aftale_ils",
        dagster_run_id=context.run_id,
        mode=config.mode,
    )

    row_count = 0
    dropped = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:

                context.log.info("Creating staging table stg.dim_Aftale_ils from arc.ils_lafth...")

                cursor.execute("DROP TABLE IF EXISTS [stg].[dim_Aftale_ils];")

                cursor.execute(
                    f"""
                    ;WITH {ILSBRUGER_OPSLAG_CTES}
                    SELECT
                        clean_code_Aftale,
                        aftale AS aftale_nummer,
                        lnr AS leverandoernummer,
                        {CLEAN_CODE_ILSLEVERANDOER_SQL} AS clean_code_ILSLeverandoer,
                        afttype AS aftaletype,
                        aftaletekst AS aftaletekst,
                        aftdto AS aftale_dato,
                        ansvar AS aftale_ansvarlig,
                        hoved_start AS hoved_start,
                        hoved_slut AS hoved_slut,
                        alle_maa_benytte,
                        deflevdage AS standard_leveringsdage,
                        sysdato,
                        clean_code_ILSBruger_ajourfoert_af,
                        aktiv,
                        fragtbel AS fragt_beloeb,
                        sw_fragt,
                        gebyrbel AS gebyr_beloeb,
                        sw_gebyr,
                        graensebel AS graense_beloeb,
                        fragtgraensebel AS fragt_graense_beloeb,
                        dw_timestamp_update
                    INTO [stg].[dim_Aftale_ils]
                    FROM (
                        SELECT
                            {CLEAN_CODE_AFTALE_SQL} AS clean_code_Aftale,
                            h.aftale,
                            h.lnr,
                            h.afttype,
                            h.txt AS aftaletekst,
                            h.aftdto,
                            h.ansvar,
                            h.[start_] AS hoved_start,
                            h.slut AS hoved_slut,
                            -- 1 = ingen lafthsgh-styring ("Benyttes af" blank i ILS) = alle
                            -- maa koebe ind; 0 = styret, se bridge.AftaleLager
                            -- Kendt begraensning: arc.ils_lafthsgh er upsert-only
                            -- (detect_deletes=False) — en ophaevet styringsraekke i
                            -- ILS forsvinder ikke af sig selv fra arc, saa flaget
                            -- forbliver 0 indtil manuel arc-oprydning/delete-detektion.
                            -- lhs/h SKAL vaere kvalificeret i korrelationen: begge
                            -- tabeller har lnr/aftale-kolonner, saa et ukvalificeret
                            -- lnr/aftale binder til det INDERSTE scope (lhs) og goer
                            -- praedikatet til en tautologi (altid sand => flaget 0 for
                            -- ALLE aftaler).
                            CASE WHEN EXISTS (
                                SELECT 1 FROM [arc].[ils_lafthsgh] lhs
                                WHERE LTRIM(RTRIM(lhs.lnr)) = LTRIM(RTRIM(h.lnr))
                                  AND LTRIM(RTRIM(lhs.aftale)) = LTRIM(RTRIM(h.aftale))
                            ) THEN 0 ELSE 1 END AS alle_maa_benytte,
                            h.deflevdage,
                            h.sysdato,
                            CAST({sql_clean_code_ilsbruger("ajourfoert", "u.ajourfoerer")} AS NVARCHAR(100))
                                AS clean_code_ILSBruger_ajourfoert_af,
                            h.aktiv,
                            h.fragtbel,
                            h.sw_fragt,
                            h.gebyrbel,
                            h.sw_gebyr,
                            h.graensebel,
                            h.fragtgraensebel,
                            h.dw_timestamp_update,
                            ROW_NUMBER() OVER (
                                PARTITION BY {CLEAN_CODE_AFTALE_SQL}
                                ORDER BY h.dw_timestamp_update DESC, h.prrowid DESC
                            ) AS rn
                        FROM [arc].[ils_lafth] h
                        CROSS APPLY (
                            SELECT {sql_ilsbruger_vaerdi("h.bruger")} AS ajourfoerer
                        ) u
                        {sql_join_ilsbruger_initialrolle("u.ajourfoerer", "ajourfoert")}
                        WHERE {HAS_AFTALE_KEY_SQL}
                    ) ranked
                    WHERE rn = 1;
                """
                )

                row_count = cursor.rowcount
                context.log.info(f"Created stg.dim_Aftale_ils with {row_count} rows")

                cursor.execute(
                    """
                    CREATE UNIQUE CLUSTERED INDEX IX_dim_aftale_ils_CleanCode_Aftale
                    ON [stg].[dim_Aftale_ils](clean_code_Aftale);
                """
                )

                conn.commit()

                cursor.execute(DROPPED_SQL)
                dropped = cursor.fetchone()[0] or 0
            finally:
                cursor.close()

        if dropped > 0:
            context.log.warning(
                f"stg.dim_Aftale_ils: {dropped} arc.ils_lafth rows have no supplier or "
                "agreement number and get no row in dim.Aftale"
            )
        dfm.complete_dfm_run(run_ctx.log_id, checkpoint_after=None, rows_affected=row_count)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.dim_Aftale_ils",
            "row_count": row_count,
            "archive_rows_without_key": dropped,
            "source_table": "arc.ils_lafth + arc.ils_lafthsgh (alle_maa_benytte)",
            "grain": "lnr + aftale (clean_code_Aftale)",
            "deduplication": "ROW_NUMBER() by clean_code_Aftale over arc.ils_lafth; the newest archive row (dw_timestamp_update, then prrowid) wins",
            "layer": "dim (Layer 1)",
            "mode": config.mode,
        }
    )
