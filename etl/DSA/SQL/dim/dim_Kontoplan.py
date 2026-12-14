# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Dimension Update: Kontoplan

Type 1 dimension from map.Kontoplan and stg.dim_Kontoplan_sydax. dw_ek_Okosted is
the account's omkostningssted (the leaf of its path) in map.Okosted.

The MERGE updates a row only when an attribute changed and inserts new accounts.
It deletes nothing: the archives keep accounts the source has removed, and the
facts still point at them.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.type1_merge import build_type1_merge_sql
from DSA.SQL.staging.stg_dim_Kontoplan_sydax import KONTOPLAN_STG_ATTRIBUTES

ATTRIBUTE_COLUMNS: tuple[str, ...] = (
    "clean_code_Kontoplan",
    *KONTOPLAN_STG_ATTRIBUTES,
    "dw_ek_Okosted",
)

# COLLATE applies to character columns only.
_NON_TEXT_COLUMNS = {
    "finanskonto_id",
    "er_lukket",
    "aktiv_fra_gruppering",
    "aktiv_til_gruppering",
    "suspenderet_gruppering",
    "aktiv_fra_art",
    "aktiv_til_art",
    "aktiv_fra_afdeling",
    "aktiv_til_afdeling",
    "aktiv_fra_omkostningssted",
    "aktiv_til_omkostningssted",
    "omkostningssted_niveau",
    "afdeling_afviger_fra_sti",
    "dw_ek_Okosted",
}

# A NULL in staging keeps the id and number the map has.
_MAP_FALLBACK = ("finanskonto_id", "kontonummer")
_SELECT_STG_ATTRIBUTES = ",\n        ".join(
    f"COALESCE(src.{c}, m.bk_{c}) AS {c}" if c in _MAP_FALLBACK else f"src.{c}"
    for c in KONTOPLAN_STG_ATTRIBUTES
)

RESOLVE_SQL = f"""
    DROP TABLE IF EXISTS #Kontoplan_Attributes;

    SELECT
        m.dw_ek_Kontoplan,
        m.clean_code_Kontoplan,
        {_SELECT_STG_ATTRIBUTES},
        COALESCE(oko.dw_ek_Okosted, -1) AS dw_ek_Okosted,
        src.okosted_kode
    INTO #Kontoplan_Attributes
    FROM [stg].[dim_Kontoplan_sydax] src
    INNER JOIN [map].[Kontoplan] m
        ON m.clean_code_Kontoplan = src.clean_code_Kontoplan
    LEFT JOIN [map].[Okosted] oko
        ON oko.clean_code_Okosted = src.okosted_kode;

    CREATE UNIQUE CLUSTERED INDEX IX_tmp_Kontoplan_Attributes
    ON #Kontoplan_Attributes (dw_ek_Kontoplan);
"""

# map_Okosted builds every path's nodes from the same hierarchy archive in the same job,
# so a leaf code missing from map.Okosted is a data-integrity error.
MISSING_OKOSTED_SQL = """
    SELECT COUNT(*), MIN(okosted_kode), MAX(okosted_kode)
    FROM #Kontoplan_Attributes
    WHERE okosted_kode IS NOT NULL AND dw_ek_Okosted = -1;
"""

MERGE_SQL = """
    DROP TABLE IF EXISTS #Kontoplan_Changes;
    CREATE TABLE #Kontoplan_Changes (merge_action NVARCHAR(10) COLLATE DATABASE_DEFAULT NOT NULL);
""" + build_type1_merge_sql(
    target="[dim].[Kontoplan]",
    source="#Kontoplan_Attributes",
    key_column="dw_ek_Kontoplan",
    attribute_columns=ATTRIBUTE_COLUMNS,
    exact_compare_columns=frozenset(ATTRIBUTE_COLUMNS) - _NON_TEXT_COLUMNS,
    output_action_into="#Kontoplan_Changes",
)

CHANGES_SQL = """
    SELECT
        COALESCE(SUM(CASE WHEN merge_action = 'INSERT' THEN 1 ELSE 0 END), 0),
        COALESCE(SUM(CASE WHEN merge_action = 'UPDATE' THEN 1 ELSE 0 END), 0)
    FROM #Kontoplan_Changes;
"""


@asset(
    group_name="erp_dimension",
    compute_kind="mssql",
    deps=[
        AssetKey(["map_Kontoplan"]),
        AssetKey(["map_Okosted"]),
        AssetKey(["erp", "stg_dim_Kontoplan_sydax"]),
    ],
    tags={
        "domain": "erp",
        "layer": "dimensions",
        "module": "datawarehouse",
        "scd": "type1",
    },
    description=(
        "Type 1 MERGE of dim.Kontoplan from map.Kontoplan and stg.dim_Kontoplan_sydax, "
        "with dw_ek_Okosted for the account's omkostningssted. Updates changed rows only "
        "and deletes nothing."
    ),
)
def dim_Kontoplan(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """MERGE dim.Kontoplan; raise when an account's leaf code is missing from map.Okosted."""
    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run("dim", "Kontoplan", dagster_run_id=context.run_id, mode=config.mode)

    logged_cp: str | None = None
    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM [stg].[dim_Kontoplan_sydax] src
                    WHERE NOT EXISTS (
                        SELECT 1 FROM [map].[Kontoplan] m
                        WHERE m.clean_code_Kontoplan = src.clean_code_Kontoplan
                    )
                    """
                )
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    context.log.warning(
                        f"Found {unmapped_rows} stg.dim_Kontoplan_sydax rows without map match"
                    )

                cursor.execute(RESOLVE_SQL)

                cursor.execute(MISSING_OKOSTED_SQL)
                missing_okosted, first_code, last_code = cursor.fetchone()
                if missing_okosted:
                    raise ValueError(
                        f"{missing_okosted} accounts have a path whose leaf is missing from "
                        f"map.Okosted (e.g. {first_code}, {last_code}). Run cs_okosted -> "
                        "stg_Okosted -> map_Okosted before dim_Kontoplan."
                    )

                cursor.execute(
                    """
                    SELECT COUNT(*), SUM(CASE WHEN dw_ek_Okosted = -1 THEN 1 ELSE 0 END)
                    FROM #Kontoplan_Attributes
                    """
                )
                resolved_rows, without_okosted = cursor.fetchone()

                cursor.execute(MERGE_SQL)
                cursor.execute(CHANGES_SQL)
                inserted, updated = cursor.fetchone()
                conn.commit()

                cursor.execute("DROP TABLE IF EXISTS #Kontoplan_Attributes")
                cursor.execute("DROP TABLE IF EXISTS #Kontoplan_Changes")
                cursor.execute("UPDATE STATISTICS [dim].[Kontoplan]")

                context.log.info(
                    f"dim.Kontoplan: {resolved_rows} accounts, {inserted} inserted, "
                    f"{updated} updated, {without_okosted} without omkostningssted (-1)"
                )
            finally:
                cursor.close()

        if config.should_advance_checkpoint:
            dfm.set_checkpoint("dim", "Kontoplan", mode=config.mode)
            logged_cp = dfm.get_checkpoint("dim", "Kontoplan")

        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=logged_cp, rows_affected=inserted + updated
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "rows_affected": inserted + updated,
            "rows_inserted": inserted,
            "rows_updated": updated,
            "unmapped_stg_rows": unmapped_rows,
            "without_okosted": without_okosted,
            "table": "dim.Kontoplan",
            "source_tables": "stg.dim_Kontoplan_sydax + map.Kontoplan + map.Okosted",
            "scd_type": "Type 1 (update in place)",
            "checkpoint_after": logged_cp,
            "mode": config.mode,
        }
    )
