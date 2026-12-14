# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Dimension Update: ILSBruger

Type 1 SCD -- MERGE from stg.dim_ILSBruger via map.ILSBruger for DW_EK resolution.

The MERGE reads only the zz_oper users (er_udledt = 0). Staging holds the full
zz_oper picture, so a dimension row that is no longer staged (the user's initials
changed or were cleared) is kept but set to ``active = 0``. The archive does not
detect deletes, so a user deleted in ILS keeps the last ``bd_aktiv`` the archive saw.

Derived users (er_udledt = 1) are inserted after the MERGE, only when their key is
not in the dimension yet; a candidate never updates an existing row, not even a
retired real user with the same initials, which is why candidates must not reach the
MERGE. The MERGE's retire branch leaves derived rows alone, because it only retires
rows that are not already ``active = 0``, and derived rows are inserted that way.
When the initials of a derived user later appear in zz_oper, the real user takes the
row over through the MERGE: same clean code, so same key, and every attribute,
er_udledt and source_table included, is overwritten.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.SQL.common.type1_merge import build_type1_merge_sql
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

# Everything the MERGE writes apart from the key.
ATTRIBUTE_COLUMNS: tuple[str, ...] = (
    "clean_code_ILSBruger",
    "initialer",
    "bruger_id",
    "identifier_staff",
    "name_text",
    "active",
    "primaer_sygehus",
    "primaer_sygehus_navn",
    "source_table",
    "er_udledt",
)

RESOLVE_SQL = """
    DROP TABLE IF EXISTS #ILSBruger_Resolved;

    -- COLLATE DATABASE_DEFAULT: a #table otherwise takes tempdb's collation, and
    -- the MERGE's EXCEPT against dim.ILSBruger fails on the collation conflict.
    CREATE TABLE #ILSBruger_Resolved (
        dw_ek_ILSBruger      INT            NOT NULL PRIMARY KEY CLUSTERED,
        clean_code_ILSBruger NVARCHAR(100)  COLLATE DATABASE_DEFAULT NOT NULL,
        initialer            NVARCHAR(6)    COLLATE DATABASE_DEFAULT NULL,
        bruger_id            NVARCHAR(20)   COLLATE DATABASE_DEFAULT NULL,
        identifier_staff     NVARCHAR(50)   COLLATE DATABASE_DEFAULT NULL,
        name_text            NVARCHAR(60)   COLLATE DATABASE_DEFAULT NULL,
        active               BIT            NULL,
        primaer_sygehus      NVARCHAR(16)   COLLATE DATABASE_DEFAULT NULL,
        primaer_sygehus_navn NVARCHAR(80)   COLLATE DATABASE_DEFAULT NULL,
        source_table         NVARCHAR(100)  COLLATE DATABASE_DEFAULT NULL,
        er_udledt            BIT            NOT NULL
    );

    INSERT INTO #ILSBruger_Resolved (
        dw_ek_ILSBruger, clean_code_ILSBruger, initialer, bruger_id, identifier_staff,
        name_text, active, primaer_sygehus, primaer_sygehus_navn, source_table, er_udledt
    )
    SELECT
        m.dw_ek_ILSBruger,
        stg.clean_code_ILSBruger,
        stg.initialer,
        stg.bruger_id,
        stg.identifier_staff,
        stg.name_text,
        stg.active,
        stg.primaer_sygehus,
        stg.primaer_sygehus_navn,
        stg.source_table,
        stg.er_udledt
    FROM [stg].[dim_ILSBruger] stg
    INNER JOIN [map].[ILSBruger] m
        ON m.clean_code_ILSBruger = stg.clean_code_ILSBruger
    WHERE stg.er_udledt = 0;
"""


MERGE_SQL = build_type1_merge_sql(
    target="[dim].[ILSBruger]",
    source="#ILSBruger_Resolved",
    key_column="dw_ek_ILSBruger",
    attribute_columns=ATTRIBUTE_COLUMNS,
    # BIT columns take no COLLATE.
    exact_compare_columns=frozenset(ATTRIBUTE_COLUMNS) - {"active", "er_udledt"},
    retire_column="active",
    retired_value=0,
)

INSERT_UDLEDT_SQL = f"""
    INSERT INTO [dim].[ILSBruger] (
        dw_ek_ILSBruger, clean_code_ILSBruger, initialer, active, source_table, er_udledt,
        dw_timestamp_insert, dw_timestamp_update
    )
    SELECT
        m.dw_ek_ILSBruger,
        s.clean_code_ILSBruger,
        s.initialer,
        0,
        s.source_table,
        1,
        {WRITE_TIMESTAMP_UTC},
        {WRITE_TIMESTAMP_UTC}
    FROM [stg].[dim_ILSBruger] s
    INNER JOIN [map].[ILSBruger] m
        ON m.clean_code_ILSBruger = s.clean_code_ILSBruger
    WHERE s.er_udledt = 1
      AND NOT EXISTS (
          SELECT 1
          FROM [dim].[ILSBruger] d
          WHERE d.dw_ek_ILSBruger = m.dw_ek_ILSBruger
      );
"""


@asset(
    group_name="erp_dimension",
    compute_kind="mssql",
    deps=[
        AssetKey(["staging_infra_erp"]),
        AssetKey(["erp", "stg_dim_ILSBruger"]),
        AssetKey(["map_ILSBruger"]),
    ],
    tags={
        "domain": "erp",
        "layer": "dimensions",
        "module": "datawarehouse",
        "scd": "type1",
    },
    description=(
        "MERGE dim.ILSBruger (Type 1 SCD) from the zz_oper users in stg.dim_ILSBruger, "
        "then insert the new derived users"
    ),
)
def dim_ILSBruger(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Dimension maintenance: MERGE ILS user attributes, then insert new derived users."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run("dim", "ILSBruger", dagster_run_id=context.run_id, mode=config.mode)

    merge_count = 0
    inserted_derived = 0
    total = 0
    active = 0
    with_identifier = 0
    derived = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                # No zz_oper user staged would deactivate every user via
                # WHEN NOT MATCHED BY SOURCE; candidates do not count.
                cursor.execute("SELECT COUNT(*) FROM [stg].[dim_ILSBruger] WHERE er_udledt = 0")
                if cursor.fetchone()[0] == 0:
                    raise ValueError(
                        "dim_ILSBruger: stg.dim_ILSBruger holds no zz_oper users. Refusing "
                        "to MERGE, because it would set every user inactive."
                    )

                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM [stg].[dim_ILSBruger] stg
                    LEFT JOIN [map].[ILSBruger] m
                        ON m.clean_code_ILSBruger = stg.clean_code_ILSBruger
                    WHERE m.dw_ek_ILSBruger IS NULL
                    """
                )
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    raise ValueError(
                        f"dim_ILSBruger: {unmapped_rows} staging rows have no match in "
                        "map.ILSBruger. Ensure map_ILSBruger runs before dim_ILSBruger."
                    )

                cursor.execute(RESOLVE_SQL)
                cursor.execute(MERGE_SQL)
                merge_count = cursor.rowcount
                cursor.execute(INSERT_UDLEDT_SQL)
                inserted_derived = cursor.rowcount
                conn.commit()

                cursor.execute("DROP TABLE IF EXISTS #ILSBruger_Resolved;")
                cursor.execute("UPDATE STATISTICS [dim].[ILSBruger];")
                # UPDATE STATISTICS is transactional and the connection is not
                # autocommit, so without this commit it is rolled back on close.
                conn.commit()

                cursor.execute(
                    """
                    SELECT
                        COUNT(*),
                        SUM(CASE WHEN active = 1 THEN 1 ELSE 0 END),
                        SUM(CASE WHEN identifier_staff IS NOT NULL THEN 1 ELSE 0 END),
                        SUM(CASE WHEN er_udledt = 1 THEN 1 ELSE 0 END)
                    FROM [dim].[ILSBruger]
                    WHERE dw_ek_ILSBruger <> -1
                    """
                )
                stats = cursor.fetchone()
                total = stats[0] or 0
                active = stats[1] or 0
                with_identifier = stats[2] or 0
                derived = stats[3] or 0
            finally:
                cursor.close()

        context.log.info(
            f"dim.ILSBruger: {merge_count} merged, {inserted_derived} derived users "
            f"inserted, {total} total ({active} active, {with_identifier} with "
            f"identifier_staff, {derived} derived)"
        )

        logged_checkpoint = None
        if config.should_advance_checkpoint:
            dfm.set_checkpoint("dim", "ILSBruger", mode=config.mode)
            logged_checkpoint = dfm.get_checkpoint("dim", "ILSBruger")
        dfm.complete_dfm_run(
            run_ctx.log_id,
            checkpoint_after=logged_checkpoint,
            rows_affected=merge_count + inserted_derived,
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "dim.ILSBruger",
            "merged_rows": merge_count,
            "inserted_derived_rows": inserted_derived,
            "total_rows": total,
            "active_rows": active,
            "rows_with_identifier_staff": with_identifier,
            "derived_rows": derived,
            "pattern": "MERGE (Type 1 SCD) + INSERT of derived users",
            "mode": config.mode,
        }
    )
