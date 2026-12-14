# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Dimension Update: Personale

Type 1 SCD -- MERGE from stg.dim_Personale via map.Personale for dw_ek resolution.

stg.dim_Personale is a full snapshot of every person a row in
stg.bridge_PersonaleKonto points to, live or not; a person none of whose rows is
live arrives with dw_is_deleted = 1. WHEN NOT MATCHED BY SOURCE therefore hits only
persons that no row points to any more (e.g. an account without RegionsId that got
one), and sets dw_is_deleted = 1 instead of deleting, with active, the account
counts and the SilkeborgData flags at 0 like a staged deleted person. A person that reappears gets
dw_is_deleted = 0 from the snapshot. The -1 row is never touched.

dw_timestamp_update moves only on a real change, so the watermark sync to DSO
carries the changed persons only.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.type1_merge import build_type1_merge_sql

# Everything the MERGE writes apart from the key.
ATTRIBUTE_COLUMNS: tuple[str, ...] = (
    "clean_code_Personale",
    "noegle_type",
    "identifier_regionsid",
    "name_text",
    "name_family",
    "name_given",
    "active",
    "antal_epj_konti",
    "antal_aktive_epj_konti",
    "koblet_til_silkeborgdata",
    "aktiv_i_silkeborgdata",
    "dw_is_deleted",
)

# No live row backs a retired person, so these read as for a staged deleted person.
RETIRED_ZERO_COLUMNS: tuple[str, ...] = (
    "active",
    "antal_epj_konti",
    "antal_aktive_epj_konti",
    "koblet_til_silkeborgdata",
    "aktiv_i_silkeborgdata",
)

_TEXT_COLUMNS = frozenset(
    {
        "clean_code_Personale",
        "noegle_type",
        "identifier_regionsid",
        "name_text",
        "name_family",
        "name_given",
    }
)

RESOLVE_SQL = """
    DROP TABLE IF EXISTS #Personale_Resolved;

    -- COLLATE DATABASE_DEFAULT: a #table otherwise takes tempdb's collation, and
    -- the MERGE's EXCEPT against dim.Personale fails on the collation conflict.
    CREATE TABLE #Personale_Resolved (
        dw_ek_Personale           INT            NOT NULL PRIMARY KEY CLUSTERED,
        clean_code_Personale      NVARCHAR(300)  COLLATE DATABASE_DEFAULT NOT NULL,
        noegle_type               NVARCHAR(20)   COLLATE DATABASE_DEFAULT NOT NULL,
        identifier_regionsid      NVARCHAR(64)   COLLATE DATABASE_DEFAULT NULL,
        name_text                 NVARCHAR(100)  COLLATE DATABASE_DEFAULT NULL,
        name_family               NVARCHAR(100)  COLLATE DATABASE_DEFAULT NULL,
        name_given                NVARCHAR(100)  COLLATE DATABASE_DEFAULT NULL,
        active                    BIT            NOT NULL,
        antal_epj_konti           INT            NOT NULL,
        antal_aktive_epj_konti    INT            NOT NULL,
        koblet_til_silkeborgdata  BIT            NOT NULL,
        aktiv_i_silkeborgdata     BIT            NOT NULL,
        dw_is_deleted             BIT            NOT NULL
    );

    INSERT INTO #Personale_Resolved (
        dw_ek_Personale, clean_code_Personale, noegle_type, identifier_regionsid,
        name_text, name_family, name_given, active, antal_epj_konti,
        antal_aktive_epj_konti, koblet_til_silkeborgdata, aktiv_i_silkeborgdata,
        dw_is_deleted
    )
    SELECT
        m.dw_ek_Personale,
        stg.clean_code_Personale,
        stg.noegle_type,
        stg.identifier_regionsid,
        stg.name_text,
        stg.name_family,
        stg.name_given,
        stg.active,
        stg.antal_epj_konti,
        stg.antal_aktive_epj_konti,
        stg.koblet_til_silkeborgdata,
        stg.aktiv_i_silkeborgdata,
        stg.dw_is_deleted
    FROM [stg].[dim_Personale] stg
    INNER JOIN [map].[Personale] m
        ON m.clean_code_Personale = stg.clean_code_Personale;
"""


MERGE_SQL = """
    DROP TABLE IF EXISTS #Personale_Changes;
    CREATE TABLE #Personale_Changes (merge_action NVARCHAR(10) COLLATE DATABASE_DEFAULT NOT NULL);
""" + build_type1_merge_sql(
    target="[dim].[Personale]",
    source="#Personale_Resolved",
    key_column="dw_ek_Personale",
    attribute_columns=ATTRIBUTE_COLUMNS,
    exact_compare_columns=_TEXT_COLUMNS,
    retire_column="dw_is_deleted",
    retired_value=1,
    retired_assignments={column: "0" for column in RETIRED_ZERO_COLUMNS},
    output_action_into="#Personale_Changes",
)

CHANGES_SQL = """
    SELECT
        SUM(CASE WHEN merge_action = 'INSERT' THEN 1 ELSE 0 END),
        SUM(CASE WHEN merge_action = 'UPDATE' THEN 1 ELSE 0 END)
    FROM #Personale_Changes;
"""


@asset(
    group_name="personale_dimension",
    compute_kind="mssql",
    deps=[
        AssetKey(["staging_infra_shared_dimensions"]),
        AssetKey(["personale", "stg_dim_Personale"]),
        AssetKey(["map_Personale"]),
        AssetKey(["bridge_PersonaleKonto"]),
    ],
    tags={
        "domain": "personale",
        "layer": "dimensions",
        "module": "datawarehouse",
        "scd": "type1",
    },
    description=(
        "MERGE dim.Personale (Type 1 SCD) from stg.dim_Personale; a person no row points "
        "to any more gets dw_is_deleted = 1"
    ),
)
def dim_Personale(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Dimension maintenance: MERGE staff persons."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run("dim", "Personale", dagster_run_id=context.run_id, mode=config.mode)

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                # An empty staging table would mark every person deleted via
                # WHEN NOT MATCHED BY SOURCE.
                cursor.execute("SELECT COUNT(*) FROM [stg].[dim_Personale]")
                if cursor.fetchone()[0] == 0:
                    raise ValueError(
                        "dim_Personale: stg.dim_Personale is empty. Refusing to MERGE, "
                        "because it would mark every person deleted."
                    )

                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM [stg].[dim_Personale] stg
                    LEFT JOIN [map].[Personale] m
                        ON m.clean_code_Personale = stg.clean_code_Personale
                    WHERE m.dw_ek_Personale IS NULL
                    """
                )
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    raise ValueError(
                        f"dim_Personale: {unmapped_rows} staging rows have no match in "
                        "map.Personale. Ensure map_Personale runs before dim_Personale."
                    )

                cursor.execute(RESOLVE_SQL)
                cursor.execute(MERGE_SQL)
                cursor.execute(CHANGES_SQL)
                inserted, updated = (int(v or 0) for v in cursor.fetchone())
                conn.commit()

                cursor.execute(
                    "DROP TABLE IF EXISTS #Personale_Resolved; "
                    "DROP TABLE IF EXISTS #Personale_Changes;"
                )
                cursor.execute("UPDATE STATISTICS [dim].[Personale];")
                # UPDATE STATISTICS is transactional and the connection is not
                # autocommit, so without this commit it is rolled back on close.
                conn.commit()

                cursor.execute(
                    """
                    SELECT
                        COUNT(*),
                        SUM(CASE WHEN dw_is_deleted = 0 THEN 1 ELSE 0 END),
                        SUM(CASE WHEN dw_is_deleted = 0 AND active = 1 THEN 1 ELSE 0 END)
                    FROM [dim].[Personale]
                    WHERE dw_ek_Personale <> -1
                    """
                )
                total, live, active = (int(v or 0) for v in cursor.fetchone())
            finally:
                cursor.close()

        context.log.info(
            f"dim.Personale: {inserted} inserted, {updated} updated, {total} total "
            f"({live} not deleted, {active} active)"
        )
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=None, rows_affected=inserted + updated
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "dim.Personale",
            "inserted_rows": inserted,
            "updated_rows": updated,
            "total_rows": total,
            "live_rows": live,
            "active_rows": active,
            "pattern": "MERGE (Type 1 SCD, soft delete)",
            "mode": config.mode,
        }
    )
