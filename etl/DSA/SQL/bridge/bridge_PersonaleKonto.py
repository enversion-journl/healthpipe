# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Bridge Asset: bridge.PersonaleKonto (DSA Layer)

One row per fhir.Practitioner row (EPJ account or SilkeborgData person) with the
dw_ek_Personale of the person it belongs to, resolved via map.Personale.
stg.bridge_PersonaleKonto is a full snapshot, rebuilt on every run, and one MERGE
on bk_practitioner_id applies it:

* A row whose person, CleanCode, staff code or dw_is_deleted changed is updated
  in place. An account can therefore move to another person, e.g. when an account
  without RegionsId gets one.
* WHEN NOT MATCHED BY SOURCE sets dw_is_deleted = 1 on a row that is no longer
  staged. No row is ever deleted.

dw_timestamp_update moves only on a real change, so the watermark sync to DSO
carries the changed rows only.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, RetryPolicy, asset
from utils.sql.collation import EXACT_MATCH_COLLATION
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

UNMAPPED_SQL = """
    SELECT COUNT(*)
    FROM [stg].[bridge_PersonaleKonto] stg
    LEFT JOIN [map].[Personale] m
        ON m.clean_code_Personale = stg.clean_code_Personale
    WHERE m.dw_ek_Personale IS NULL;
"""

RESOLVE_SQL = f"""
    DROP TABLE IF EXISTS #PersonaleKonto_Resolved;

    CREATE TABLE #PersonaleKonto_Resolved (
        bk_practitioner_id   NVARCHAR(255) COLLATE DATABASE_DEFAULT NOT NULL PRIMARY KEY CLUSTERED,
        bk_identifier_staff  NVARCHAR(64)  COLLATE {EXACT_MATCH_COLLATION} NULL,
        bk_source_table      NVARCHAR(100) COLLATE DATABASE_DEFAULT NOT NULL,
        clean_code_Personale NVARCHAR(300) COLLATE DATABASE_DEFAULT NOT NULL,
        dw_ek_Personale      INT NOT NULL,
        dw_is_deleted        BIT NOT NULL
    );

    INSERT INTO #PersonaleKonto_Resolved (
        bk_practitioner_id, bk_identifier_staff, bk_source_table,
        clean_code_Personale, dw_ek_Personale, dw_is_deleted
    )
    SELECT
        stg.bk_practitioner_id,
        stg.bk_identifier_staff,
        stg.bk_source_table,
        stg.clean_code_Personale,
        m.dw_ek_Personale,
        stg.dw_is_deleted
    FROM [stg].[bridge_PersonaleKonto] stg
    INNER JOIN [map].[Personale] m
        ON m.clean_code_Personale = stg.clean_code_Personale;
"""

DUPLICATE_STAFF_CODES_SQL = """
    SELECT COUNT(*) FROM (
        SELECT bk_identifier_staff FROM #PersonaleKonto_Resolved
        WHERE bk_identifier_staff IS NOT NULL AND dw_is_deleted = 0
        GROUP BY bk_identifier_staff HAVING COUNT(*) > 1
    ) s;
"""

MERGE_SQL = f"""
    DROP TABLE IF EXISTS #PersonaleKonto_Changes;

    CREATE TABLE #PersonaleKonto_Changes (
        merge_action        NVARCHAR(10) COLLATE DATABASE_DEFAULT NOT NULL,
        old_dw_ek_Personale INT NULL,
        new_dw_ek_Personale INT NULL,
        old_dw_is_deleted   BIT NULL,
        new_dw_is_deleted   BIT NULL
    );

    MERGE INTO [bridge].[PersonaleKonto] AS tgt
    USING #PersonaleKonto_Resolved AS src
        ON tgt.bk_practitioner_id = src.bk_practitioner_id
    WHEN MATCHED AND EXISTS (
        SELECT src.dw_ek_Personale,
               src.clean_code_Personale COLLATE {EXACT_MATCH_COLLATION},
               src.bk_identifier_staff COLLATE {EXACT_MATCH_COLLATION},
               src.dw_is_deleted
        EXCEPT
        SELECT tgt.dw_ek_Personale,
               tgt.clean_code_Personale COLLATE {EXACT_MATCH_COLLATION},
               tgt.bk_identifier_staff COLLATE {EXACT_MATCH_COLLATION},
               tgt.dw_is_deleted
    ) THEN UPDATE SET
        tgt.dw_ek_Personale = src.dw_ek_Personale,
        tgt.clean_code_Personale = src.clean_code_Personale,
        tgt.bk_identifier_staff = src.bk_identifier_staff,
        tgt.dw_is_deleted = src.dw_is_deleted,
        tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
    WHEN NOT MATCHED BY TARGET THEN INSERT (
        bk_practitioner_id, bk_identifier_staff, bk_source_table,
        clean_code_Personale, dw_ek_Personale, dw_is_deleted,
        dw_timestamp_insert, dw_timestamp_update
    ) VALUES (
        src.bk_practitioner_id, src.bk_identifier_staff, src.bk_source_table,
        src.clean_code_Personale, src.dw_ek_Personale, src.dw_is_deleted,
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    )
    WHEN NOT MATCHED BY SOURCE AND tgt.dw_is_deleted = 0 THEN UPDATE SET
        tgt.dw_is_deleted = 1,
        tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
    OUTPUT $action, deleted.dw_ek_Personale, inserted.dw_ek_Personale,
           deleted.dw_is_deleted, inserted.dw_is_deleted
    INTO #PersonaleKonto_Changes (
        merge_action, old_dw_ek_Personale, new_dw_ek_Personale,
        old_dw_is_deleted, new_dw_is_deleted
    );
"""

CHANGES_SQL = """
    SELECT
        SUM(CASE WHEN merge_action = 'INSERT' THEN 1 ELSE 0 END),
        SUM(CASE WHEN merge_action = 'UPDATE' THEN 1 ELSE 0 END),
        SUM(CASE WHEN merge_action = 'UPDATE' AND old_dw_ek_Personale <> new_dw_ek_Personale
                 THEN 1 ELSE 0 END),
        SUM(CASE WHEN merge_action = 'UPDATE' AND old_dw_is_deleted = 0 AND new_dw_is_deleted = 1
                 THEN 1 ELSE 0 END)
    FROM #PersonaleKonto_Changes;
"""


@asset(
    group_name="personale_dimension",
    compute_kind="mssql",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    deps=[
        AssetKey(["staging_infra_shared_dimensions"]),
        AssetKey(["personale", "stg_dim_Personale"]),
        AssetKey(["map_Personale"]),
    ],
    tags={"domain": "personale", "layer": "bridge", "module": "datawarehouse"},
    description=(
        "bridge.PersonaleKonto: one row per fhir.Practitioner row -> dw_ek_Personale, "
        "MERGEd on bk_practitioner_id from the full snapshot in stg.bridge_PersonaleKonto. "
        "A row can move to another person; a row no longer staged gets dw_is_deleted = 1."
    ),
)
def bridge_PersonaleKonto(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """MERGE bridge.PersonaleKonto from stg.bridge_PersonaleKonto via map.Personale."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "bridge", "PersonaleKonto", dagster_run_id=context.run_id, mode=config.mode
    )

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                # An empty snapshot would mark every row deleted via NOT MATCHED BY SOURCE.
                cursor.execute("SELECT COUNT(*) FROM [stg].[bridge_PersonaleKonto]")
                if cursor.fetchone()[0] == 0:
                    raise ValueError(
                        "bridge_PersonaleKonto: stg.bridge_PersonaleKonto is empty. Refusing "
                        "to MERGE, because it would mark every row deleted."
                    )

                cursor.execute(UNMAPPED_SQL)
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    raise ValueError(
                        f"bridge_PersonaleKonto: {unmapped_rows} staging rows have no match in "
                        "map.Personale. Ensure map_Personale runs before bridge_PersonaleKonto."
                    )

                cursor.execute(RESOLVE_SQL)
                cursor.execute(DUPLICATE_STAFF_CODES_SQL)
                staff_codes_on_two_rows = int(cursor.fetchone()[0] or 0)
                if staff_codes_on_two_rows:
                    raise ValueError(
                        f"bridge_PersonaleKonto: {staff_codes_on_two_rows} live staff codes are "
                        "held by more than one row. Refusing to MERGE."
                    )

                cursor.execute(MERGE_SQL)
                cursor.execute(CHANGES_SQL)
                inserted, updated, moved, deleted = (int(v or 0) for v in cursor.fetchone())
                conn.commit()

                cursor.execute(
                    "DROP TABLE IF EXISTS #PersonaleKonto_Resolved; "
                    "DROP TABLE IF EXISTS #PersonaleKonto_Changes;"
                )
                cursor.execute("UPDATE STATISTICS [bridge].[PersonaleKonto];")
                # UPDATE STATISTICS is transactional and the connection is not
                # autocommit, so without this commit it is rolled back on close.
                conn.commit()

                cursor.execute(
                    """
                    SELECT COUNT(*), SUM(CASE WHEN dw_is_deleted = 0 THEN 1 ELSE 0 END)
                    FROM [bridge].[PersonaleKonto]
                    """
                )
                total, live = (int(v or 0) for v in cursor.fetchone())
            finally:
                cursor.close()

        context.log.info(
            f"bridge.PersonaleKonto: {inserted} new, {updated} updated ({moved} moved to "
            f"another person, {deleted} newly deleted), {total} total, {live} live"
        )
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=None, rows_affected=inserted + updated
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "bridge.PersonaleKonto",
            "inserted_rows": inserted,
            "updated_rows": updated,
            "rows_moved_to_another_person": moved,
            "rows_newly_deleted": deleted,
            "total_rows": total,
            "live_rows": live,
            "pattern": "MERGE (full snapshot, soft delete)",
            "mode": config.mode,
        }
    )
