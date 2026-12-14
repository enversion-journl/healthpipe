# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Dimension Update: Aftale

Type 1 SCD maintenance for dim.Aftale — one row per dw_ek_Aftale.

The dimension carries every agreement that has a header in ILS: active, expired
and deleted agreements alike, with or without item lines. The source
removes an agreement once it expires, and the archive keeps it
(detect_deletes=False) because historical purchases reference it. There is
therefore no soft delete here: an expired agreement is simply an agreement
whose hoved_slut lies in the past.

The business key is (lnr, aftale). Where the archive holds several rows for
that key — arc.ils_lafth upserts on prrowid alone — the newest archive row
wins. That choice is made in stg_dim_Aftale_ils, so staging already delivers
one row per agreement.

alle_maa_benytte: 1 = no lafthsgh steering ("Benyttes af" blank in ILS) = every
hospital/warehouse may buy on the agreement; 0 = steered, see bridge.AftaleLager.

dim.ILSLeverandoer is an outrigger of this dimension; the supplier's CVR is
reached through dim.ILSLeverandoer.dw_ek_Kreditor.

dw_ek_ILSBruger_ajourfoert_af (the user who last updated the agreement) is resolved here
via map.ILSBruger, from the CleanCode stg_dim_Aftale_ils stages. It is -1 only when
staging gave the agreement no CleanCode (blank, over 6 characters or a list); any other
unmatched value points at a derived user. A CleanCode that map.ILSBruger does not hold
raises (check_ilsbruger_mapped): the map is insert-only, so a full_load can stage a user
that map_ILSBruger has not minted yet. The dimension is restaged in full on every run, so
an agreement whose user appears in ILS later is resolved on the next run.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.dato_dimension import dato_key, dato_tid
from DSA.SQL.common.ilsbruger_map_guard import check_ilsbruger_mapped
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

# Attributes that constitute a change. Without a change guard the MERGE would
# update every row on every run, and dw_timestamp_update would stop being a
# change signal.
_CHANGE_CHECK = """
                   ISNULL(tgt.clean_code_Aftale, '') <> ISNULL(src.clean_code_Aftale, '')
                OR ISNULL(tgt.aftale_nummer, '') <> ISNULL(src.aftale_nummer, '')
                OR ISNULL(tgt.leverandoernummer, '') <> ISNULL(src.leverandoernummer, '')
                OR ISNULL(tgt.dw_ek_ILSLeverandoer, -1) <> ISNULL(src.dw_ek_ILSLeverandoer, -1)
                OR ISNULL(tgt.aftale_ansvarlig, '') <> ISNULL(src.aftale_ansvarlig, '')
                OR ISNULL(CAST(tgt.aftale_dato AS datetime2(0)), '1900-01-01') <>
                   ISNULL(CAST(src.aftale_dato AS datetime2(0)), '1900-01-01')
                OR ISNULL(tgt.aftaletype, '') <> ISNULL(src.aftaletype, '')
                OR ISNULL(tgt.aftaletekst, '') <> ISNULL(src.aftaletekst, '')
                OR ISNULL(CAST(tgt.hoved_start AS datetime2(0)), '1900-01-01') <>
                   ISNULL(CAST(src.hoved_start AS datetime2(0)), '1900-01-01')
                OR ISNULL(CAST(tgt.hoved_slut AS datetime2(0)), '1900-01-01') <>
                   ISNULL(CAST(src.hoved_slut AS datetime2(0)), '1900-01-01')
                OR ISNULL(tgt.alle_maa_benytte, 1) <> ISNULL(src.alle_maa_benytte, 1)
                OR ISNULL(tgt.standard_leveringsdage, -1) <> ISNULL(src.standard_leveringsdage, -1)
                OR ISNULL(tgt.dw_ek_Dato_sysdato, -1) <> ISNULL(src.dw_ek_Dato_sysdato, -1)
                OR ISNULL(CAST(tgt.dato_tid_sysdato AS datetime2(0)), '1900-01-01') <>
                   ISNULL(CAST(src.dato_tid_sysdato AS datetime2(0)), '1900-01-01')
                OR tgt.dw_ek_ILSBruger_ajourfoert_af <> src.dw_ek_ILSBruger_ajourfoert_af
                -- BIT columns compare through a sentinel OUTSIDE the BIT domain:
                -- with ISNULL(..., 0) a NULL <-> 0 transition is invisible, and the
                -- post-migration backfill would never lift NULL to a source 0.
                OR ISNULL(CAST(tgt.aktiv AS TINYINT), 255) <> ISNULL(CAST(src.aktiv AS TINYINT), 255)
                OR ISNULL(tgt.fragt_beloeb, -1) <> ISNULL(src.fragt_beloeb, -1)
                OR ISNULL(CAST(tgt.sw_fragt AS TINYINT), 255) <> ISNULL(CAST(src.sw_fragt AS TINYINT), 255)
                OR ISNULL(tgt.gebyr_beloeb, -1) <> ISNULL(src.gebyr_beloeb, -1)
                OR ISNULL(CAST(tgt.sw_gebyr AS TINYINT), 255) <> ISNULL(CAST(src.sw_gebyr AS TINYINT), 255)
                OR ISNULL(tgt.graense_beloeb, -1) <> ISNULL(src.graense_beloeb, -1)
                OR ISNULL(tgt.fragt_graense_beloeb, -1) <> ISNULL(src.fragt_graense_beloeb, -1)
"""

MERGE_SQL = f"""
    MERGE [dim].[Aftale] AS tgt
    USING #Aftale_Source AS src
        ON tgt.dw_ek_Aftale = src.dw_ek_Aftale

    WHEN MATCHED AND (
        {_CHANGE_CHECK.strip()}
    ) THEN
        UPDATE SET
            tgt.clean_code_Aftale = src.clean_code_Aftale,
            tgt.aftale_nummer = src.aftale_nummer,
            tgt.leverandoernummer = src.leverandoernummer,
            tgt.dw_ek_ILSLeverandoer = src.dw_ek_ILSLeverandoer,
            tgt.aftale_dato = src.aftale_dato,
            tgt.aftale_ansvarlig = src.aftale_ansvarlig,
            tgt.aftaletype = src.aftaletype,
            tgt.aftaletekst = src.aftaletekst,
            tgt.hoved_start = src.hoved_start,
            tgt.hoved_slut = src.hoved_slut,
            tgt.alle_maa_benytte = src.alle_maa_benytte,
            tgt.standard_leveringsdage = src.standard_leveringsdage,
            tgt.dw_ek_Dato_sysdato = src.dw_ek_Dato_sysdato,
            tgt.dato_tid_sysdato = src.dato_tid_sysdato,
            tgt.dw_ek_ILSBruger_ajourfoert_af = src.dw_ek_ILSBruger_ajourfoert_af,
            tgt.aktiv = src.aktiv,
            tgt.fragt_beloeb = src.fragt_beloeb,
            tgt.sw_fragt = src.sw_fragt,
            tgt.gebyr_beloeb = src.gebyr_beloeb,
            tgt.sw_gebyr = src.sw_gebyr,
            tgt.graense_beloeb = src.graense_beloeb,
            tgt.fragt_graense_beloeb = src.fragt_graense_beloeb,
            tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}

    WHEN NOT MATCHED BY TARGET THEN
        INSERT (
            dw_ek_Aftale,
            clean_code_Aftale,
            aftale_nummer,
            leverandoernummer,
            dw_ek_ILSLeverandoer,
            aftale_dato,
            aftale_ansvarlig,
            aftaletype,
            aftaletekst,
            hoved_start,
            hoved_slut,
            alle_maa_benytte,
            standard_leveringsdage,
            dw_ek_Dato_sysdato,
            dato_tid_sysdato,
            dw_ek_ILSBruger_ajourfoert_af,
            aktiv,
            fragt_beloeb,
            sw_fragt,
            gebyr_beloeb,
            sw_gebyr,
            graense_beloeb,
            fragt_graense_beloeb,
            dw_timestamp_insert,
            dw_timestamp_update
        )
        VALUES (
            src.dw_ek_Aftale,
            src.clean_code_Aftale,
            src.aftale_nummer,
            src.leverandoernummer,
            src.dw_ek_ILSLeverandoer,
            src.aftale_dato,
            src.aftale_ansvarlig,
            src.aftaletype,
            src.aftaletekst,
            src.hoved_start,
            src.hoved_slut,
            src.alle_maa_benytte,
            src.standard_leveringsdage,
            src.dw_ek_Dato_sysdato,
            src.dato_tid_sysdato,
            src.dw_ek_ILSBruger_ajourfoert_af,
            src.aktiv,
            src.fragt_beloeb,
            src.sw_fragt,
            src.gebyr_beloeb,
            src.sw_gebyr,
            src.graense_beloeb,
            src.fragt_graense_beloeb,
            {WRITE_TIMESTAMP_UTC},
            {WRITE_TIMESTAMP_UTC}
        )
    OUTPUT $action;
"""


@asset(
    group_name="erp_dimension",
    compute_kind="mssql",
    deps=[
        AssetKey(["map_Aftale"]),
        AssetKey(["map_ILSLeverandoer"]),
        AssetKey(["map_ILSBruger"]),
        AssetKey(["erp", "stg_dim_Aftale_ils"]),
    ],
    tags={
        "domain": "erp",
        "layer": "dimensions",
        "module": "datawarehouse",
        "scd": "type1",
    },
    description="Type 1 SCD sync for dim.Aftale using map.Aftale + stg.dim_Aftale_ils",
)
def dim_Aftale(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Dimension table maintenance: Type 1 upsert for aftaler."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "dim",
        "Aftale",
        dagster_run_id=context.run_id,
        mode=config.mode,
    )

    inserted = 0
    updated = 0
    unmapped_rows = 0
    total_rows = 0
    missing_ilsleverandoer = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                context.log.info("Starting Aftale Type 1 sync...")

                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM [stg].[dim_Aftale_ils] s
                    LEFT JOIN [map].[Aftale] m
                        ON m.clean_code_Aftale = s.clean_code_Aftale
                    WHERE m.dw_ek_Aftale IS NULL
                """
                )
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    context.log.warning(
                        f"Found {unmapped_rows} stg.dim_Aftale_ils rows without map match"
                    )

                check_ilsbruger_mapped(
                    cursor,
                    "dim_Aftale",
                    "[stg].[dim_Aftale_ils]",
                    ("clean_code_ILSBruger_ajourfoert_af",),
                )

                cursor.execute(
                    f"""
                DROP TABLE IF EXISTS #Aftale_Source;

                SELECT
                    m.dw_ek_Aftale,
                    s.clean_code_Aftale,
                    s.aftale_nummer,
                    s.leverandoernummer,
                    COALESCE(ml.dw_ek_ILSLeverandoer, -1) AS dw_ek_ILSLeverandoer,
                    s.aftaletype,
                    s.aftaletekst,
                    s.aftale_dato,
                    s.aftale_ansvarlig,
                    s.hoved_start,
                    s.hoved_slut,
                    s.alle_maa_benytte,
                    s.standard_leveringsdage,
                    {dato_key('s.sysdato')} AS dw_ek_Dato_sysdato,
                    {dato_tid('s.sysdato')} AS dato_tid_sysdato,
                    COALESCE(ub_map.dw_ek_ILSBruger, -1) AS dw_ek_ILSBruger_ajourfoert_af,
                    s.aktiv,
                    s.fragt_beloeb,
                    s.sw_fragt,
                    s.gebyr_beloeb,
                    s.sw_gebyr,
                    s.graense_beloeb,
                    s.fragt_graense_beloeb
                INTO #Aftale_Source
                FROM [stg].[dim_Aftale_ils] s
                LEFT JOIN [map].[Aftale] m
                    ON m.clean_code_Aftale = s.clean_code_Aftale
                LEFT JOIN [map].[ILSLeverandoer] ml
                    ON ml.clean_code_ILSLeverandoer = s.clean_code_ILSLeverandoer
                -- ILSBRUGER_ + initials: the user lafth names, or a derived user
                LEFT JOIN [map].[ILSBruger] ub_map
                    ON ub_map.clean_code_ILSBruger = s.clean_code_ILSBruger_ajourfoert_af
                WHERE m.dw_ek_Aftale IS NOT NULL;

                CREATE UNIQUE CLUSTERED INDEX IX_Aftale_Source_EK
                ON #Aftale_Source(dw_ek_Aftale);
            """
                )

                cursor.execute(MERGE_SQL)
                actions = cursor.fetchall()
                inserted = sum(1 for row in actions if row[0] == "INSERT")
                updated = sum(1 for row in actions if row[0] == "UPDATE")

                cursor.execute("DROP TABLE IF EXISTS #Aftale_Source;")

                conn.commit()

                cursor.execute("UPDATE STATISTICS [dim].[Aftale]")

                cursor.execute(
                    """
                    SELECT
                        COUNT(*),
                        COALESCE(SUM(CASE WHEN dw_ek_ILSLeverandoer = -1 THEN 1 ELSE 0 END), 0)
                    FROM [dim].[Aftale]
                    WHERE dw_ek_Aftale <> -1
                """
                )
                total_rows, missing_ilsleverandoer = (v or 0 for v in cursor.fetchone())

                context.log.info(
                    "Aftale Type 1 sync complete: "
                    f"inserted={inserted}, updated={updated}, total={total_rows}"
                )
                if missing_ilsleverandoer:
                    context.log.warning(
                        f"dim.Aftale: {missing_ilsleverandoer} of {total_rows} agreements have "
                        "a supplier that map.ILSLeverandoer does not hold "
                        "(dw_ek_ILSLeverandoer = -1)"
                    )
            finally:
                cursor.close()

        rows_affected = inserted + updated
        logged_checkpoint = None
        if config.should_advance_checkpoint:
            dfm.set_checkpoint("dim", "Aftale", mode=config.mode)
            logged_checkpoint = dfm.get_checkpoint("dim", "Aftale")
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=logged_checkpoint, rows_affected=rows_affected
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "dim.Aftale",
            "inserted": inserted,
            "updated": updated,
            "unmapped_stg_rows": unmapped_rows,
            "total_rows": total_rows,
            "missing_ilsleverandoer_fk": missing_ilsleverandoer,
            "scd_type": "Type 1",
            "grain": "one row per dw_ek_Aftale (lnr + aftale)",
            "source_table": "stg.dim_Aftale_ils",
            "mode": config.mode,
        }
    )
