# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
ref.Patient_Address_To_Borger — version-mapping for dim.Borger's T2 history.

Assigns dw_sk_Borger (INT IDENTITY) per (patient x address-period) and
derives non-overlapping half-open [dw_valid_from, dw_valid_to) intervals
from address_period_start via LEAD(). address_period_end does NOT
influence dw_valid_to — this guarantees fact-table joins on
  WHERE event_date >= dw_valid_from AND event_date < dw_valid_to
always match exactly one row, even when source data has overlapping
period_end values.

Patient-scoped MERGE with delta: patients whose fhir.Patient or
fhir.Patient_Address last_updated exceeds the checkpoint are reprocessed.
For each such patient, ALL live address periods (pa.dw_is_deleted = 0) are
rebuilt via LEAD to keep dw_valid_to consistent. Soft-deleted rows
(dw_is_deleted = 1) are flagged when a (patient_id, address_period_start)
disappears from the rebuilt set. Every row of such a patient gets a new
dw_timestamp_update, also when the row itself is unchanged, because
dim_Borger selects its patients from these timestamps.

Rules implemented:
  1. Sort per patient_id by address_period_start ASC; tiebreak by
     last_updated DESC (matches the dedup pattern in fhir.Patient_Address).
  2. dw_valid_from = address_period_start, except the first row per
     patient (smallest address_period_start) is forced to '1900-01-01'.
  3. dw_valid_to = LEAD(address_period_start); last row per patient
     gets '9999-12-31 23:59:59'. Half-open: no -1 second.
  4. dw_is_current = 1 where dw_valid_to = '9999-12-31 23:59:59'.

Patients with no rows in fhir.Patient_Address still get one default row
(address_period_start = '1900-01-01', dw_valid_from/dw_valid_to = full sentinel
range) so dim.Borger has a current version for every borger.

A citizen with name and address protection who has rows in
ref.BeskyttetPatientKommune gets one version per change of populationsansvar
instead, built from those rows and ref.KommuneToPopulationsansvar; the version
carries its populationsansvar. The first version keeps the citizen's earliest live
key, and a version starting on a change keeps the key of the period it starts
with. Every run rebuilds all protected citizens, so a changed mapping moves the
versions; only rows that change are written. A protected citizen's retired
versions get the empty validity 1900-01-01 to 1900-01-01, no period end and no
populationsansvar.
"""

import dagster as dg
from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.etl_thresholds import check_soft_delete_threshold, get_soft_delete_threshold
from core.resources import MSSQLResource
from DSA.FHIR.Patient.patient_protected_municipality import TABLE as PROTECTED_TABLE
from DSA.SQL.ref.kommune_to_populationsansvar import REF_TABLE as KOMMUNE_TABLE
from DSA.SQL.ref.kommune_to_populationsansvar import (
    kommunekode_key_sql,
    malformed_kommunekode_sql,
)
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

# The empty validity of a protected citizen's retired version: no lookup falls inside it.
HIDDEN_DATE = "CAST('1900-01-01' AS datetime2(0))"


def _global_temp_table(base: str, run_id: str) -> str:
    """Build a session-unique global temp table name."""
    safe_run_id = "".join(ch for ch in run_id if ch.isalnum())[:20]
    return f"##{base}_{safe_run_id}"


@dg.asset(
    group_name="ref",
    compute_kind="mssql",
    deps=["sof_patient_address_dfm", "ref_patient_borger", "ref_KommuneToPopulationsansvar"],
    tags={"layer": "ref", "module": "shared_dimensions", "domain": "ref", "scd_type": "type2"},
    description=(
        "ref.Patient_Address_To_Borger — INT IDENTITY dw_sk_Borger per "
        "(patient x address-period) with non-overlapping half-open "
        "[dw_valid_from, dw_valid_to) derived via LEAD(address_period_start). "
        "A protected citizen gets one version per change of populationsansvar. "
        "Patient-scoped MERGE with DFM checkpoint; protected citizens every run."
    ),
)
def ref_patient_address_borger(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> dg.MaterializeResult:
    """Merge ref.Patient_Address_To_Borger using patient-scoped delta from fhir.Patient_Address."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "ref",
        "Patient_Address_To_Borger",
        dagster_run_id=context.run_id,
        mode=config.mode,
    )
    checkpoint = run_ctx.checkpoint

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cp_param = checkpoint or "1900-01-01"
                changed_patients_table = _global_temp_table("changed_patients_pab", context.run_id)
                staged_rows_table = _global_temp_table("tmp_pab", context.run_id)
                merge_out_table = _global_temp_table("merge_out_pab", context.run_id)
                protected_table = _global_temp_table("protected_pab", context.run_id)
                shifts_table = _global_temp_table("shifts_pab", context.run_id)
                temp_tables = (
                    merge_out_table,
                    staged_rows_table,
                    changed_patients_table,
                    protected_table,
                    shifts_table,
                )

                context.log.info(
                    f"Patient-scoped MERGE for ref.Patient_Address_To_Borger "
                    f"(checkpoint: {checkpoint})..."
                )

                for table_name in temp_tables:
                    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")

                try:
                    cursor.execute(
                        f"""
                        SELECT
                            patient_id,
                            CAST(MAX(source_changed) AS BIT) AS source_changed
                        INTO {changed_patients_table}
                        FROM (
                            SELECT patient_id, 1 AS source_changed FROM [fhir].[Patient]
                            WHERE last_updated > ?
                            UNION ALL
                            SELECT patient_id, 1 FROM [fhir].[Patient_Address]
                            WHERE last_updated > ?
                            UNION ALL
                            SELECT patient_id, 0 FROM [fhir].[Patient]
                            WHERE address_protection = 1
                        ) changed
                        GROUP BY patient_id
                        """,
                        [cp_param, cp_param],
                    )
                    cursor.execute(f"SELECT COUNT(*) FROM {changed_patients_table}")
                    changed_count = cursor.fetchone()[0]
                    context.log.info(f"Found {changed_count} changed patients since {checkpoint}")

                    if changed_count == 0:
                        conn.commit()
                        cursor.execute("SELECT COUNT(*) FROM [ref].[Patient_Address_To_Borger]")
                        total = cursor.fetchone()[0]
                        cursor.execute(
                            "SELECT COUNT(*) FROM [ref].[Patient_Address_To_Borger] "
                            "WHERE dw_is_current = 1 AND dw_is_deleted = 0"
                        )
                        current = cursor.fetchone()[0]
                        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=0)
                        return dg.MaterializeResult(
                            metadata={
                                "changed_patients": 0,
                                "merge_affected": 0,
                                "soft_deleted_this_run": 0,
                                "threshold": get_soft_delete_threshold(
                                    "ref.Patient_Address_To_Borger", config.soft_delete_threshold
                                ),
                                "current_versions": current,
                                "total_versions": total,
                                "checkpoint_before": checkpoint,
                                "checkpoint_after": checkpoint,
                                "table": "ref.Patient_Address_To_Borger",
                                "mode": config.mode,
                            }
                        )

                    cursor.execute(
                        f"""
                        SELECT DISTINCT p.patient_id
                        INTO {protected_table}
                        FROM [fhir].[Patient] AS p
                        WHERE p.address_protection = 1
                          AND p.patient_id IN (SELECT patient_id FROM {changed_patients_table})
                          AND EXISTS (
                              SELECT 1 FROM {PROTECTED_TABLE} AS k
                              WHERE k.patient_id = p.patient_id
                          )
                        """
                    )
                    cursor.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM {PROTECTED_TABLE} AS k
                        WHERE k.patient_id IN (SELECT patient_id FROM {protected_table})
                          AND {malformed_kommunekode_sql("k.kommunekode")}
                        """
                    )
                    malformed_kommunekoder = cursor.fetchone()[0]
                    if malformed_kommunekoder:
                        context.log.warning(
                            f"ref.Patient_Address_To_Borger: {malformed_kommunekoder} period(s) "
                            f"of protected citizens have a municipality code that is not one to "
                            f"four digits and get no populationsansvar."
                        )
                    # One row per change of populationsansvar. The first keeps the citizen's
                    # earliest live key, unless that key is not before the next change.
                    cursor.execute(
                        f"""
                        WITH Periods AS (
                            SELECT
                                k.patient_id,
                                k.periode_start,
                                r.populationsansvar,
                                LAG(r.populationsansvar) OVER (
                                    PARTITION BY k.patient_id ORDER BY k.periode_start
                                ) AS previous_populationsansvar,
                                ROW_NUMBER() OVER (
                                    PARTITION BY k.patient_id ORDER BY k.periode_start
                                ) AS period_no
                            FROM {PROTECTED_TABLE} AS k
                            INNER JOIN {protected_table} AS pt
                                ON pt.patient_id = k.patient_id
                            LEFT JOIN {KOMMUNE_TABLE} AS r
                                ON r.kommunekode = {kommunekode_key_sql("k.kommunekode")}
                        ),
                        Shifts AS (
                            SELECT
                                patient_id,
                                periode_start,
                                populationsansvar,
                                ROW_NUMBER() OVER (
                                    PARTITION BY patient_id ORDER BY periode_start
                                ) AS shift_no,
                                LEAD(periode_start) OVER (
                                    PARTITION BY patient_id ORDER BY periode_start
                                ) AS next_shift_start
                            FROM Periods
                            WHERE period_no = 1
                               OR NOT EXISTS (
                                   SELECT previous_populationsansvar
                                   INTERSECT SELECT populationsansvar
                               )
                        ),
                        EarliestKey AS (
                            SELECT patient_id, MIN(address_period_start) AS earliest_key
                            FROM [ref].[Patient_Address_To_Borger]
                            WHERE dw_is_deleted = 0
                              AND patient_id IN (SELECT patient_id FROM {protected_table})
                            GROUP BY patient_id
                        )
                        SELECT
                            s.patient_id,
                            CASE
                                WHEN s.shift_no > 1 THEN s.periode_start
                                WHEN e.earliest_key IS NOT NULL
                                 AND (s.next_shift_start IS NULL
                                      OR e.earliest_key < s.next_shift_start)
                                    THEN e.earliest_key
                                ELSE CAST('1900-01-01' AS datetime2(0))
                            END AS address_period_start,
                            s.populationsansvar
                        INTO {shifts_table}
                        FROM Shifts AS s
                        LEFT JOIN EarliestKey AS e
                            ON e.patient_id = s.patient_id
                        """
                    )

                    cursor.execute(
                        f"""
                        WITH SourceWithDefaults AS (
                            SELECT
                                rpb.patient_id,
                                rpb.cpr, rpb.x_ecpr, rpb.d_ecpr,
                                -- Both period columns are DATETIME2(0), normalised
                                -- once at load. No cast and no COALESCE:
                                -- address_period_start is NOT NULL with the
                                -- 1900-01-01 sentinel already applied.
                                pa.address_period_start,
                                pa.address_period_end,
                                pa.last_updated,
                                CAST(NULL AS NVARCHAR(50)) AS populationsansvar
                            FROM [ref].[PatientToBorger] rpb
                            INNER JOIN [fhir].[Patient_Address] pa
                                ON pa.patient_id = rpb.patient_id
                               AND pa.dw_is_deleted = 0
                            WHERE rpb.dw_is_deleted = 0
                              AND rpb.patient_id IN (SELECT patient_id FROM {changed_patients_table})
                              AND rpb.patient_id NOT IN (SELECT patient_id FROM {protected_table})

                            UNION ALL

                            SELECT
                                rpb.patient_id,
                                rpb.cpr, rpb.x_ecpr, rpb.d_ecpr,
                                CAST('1900-01-01' AS datetime2(0)),
                                NULL,
                                NULL,
                                NULL
                            FROM [ref].[PatientToBorger] rpb
                            WHERE rpb.dw_is_deleted = 0
                              AND rpb.patient_id IN (SELECT patient_id FROM {changed_patients_table})
                              AND rpb.patient_id NOT IN (SELECT patient_id FROM {protected_table})
                              AND NOT EXISTS (
                                  SELECT 1 FROM [fhir].[Patient_Address] pa
                                  WHERE pa.patient_id = rpb.patient_id
                                    AND pa.dw_is_deleted = 0
                              )

                            UNION ALL

                            SELECT
                                rpb.patient_id,
                                rpb.cpr, rpb.x_ecpr, rpb.d_ecpr,
                                s.address_period_start,
                                NULL,
                                NULL,
                                s.populationsansvar
                            FROM [ref].[PatientToBorger] rpb
                            INNER JOIN {shifts_table} s
                                ON s.patient_id = rpb.patient_id
                            WHERE rpb.dw_is_deleted = 0
                        ),
                        Deduped AS (
                            SELECT *,
                                ROW_NUMBER() OVER (
                                    PARTITION BY patient_id, address_period_start
                                    ORDER BY last_updated DESC, address_period_end DESC
                                ) AS rn
                            FROM SourceWithDefaults
                        ),
                        WithPeriods AS (
                            SELECT
                                patient_id, cpr, x_ecpr, d_ecpr,
                                address_period_start, address_period_end, populationsansvar,
                                CASE
                                    WHEN address_period_start =
                                         MIN(address_period_start) OVER (PARTITION BY patient_id)
                                        THEN CAST('1900-01-01' AS datetime2(0))
                                    ELSE address_period_start
                                END AS dw_valid_from,
                                COALESCE(
                                    LEAD(address_period_start) OVER (
                                        PARTITION BY patient_id
                                        ORDER BY address_period_start
                                    ),
                                    CAST('9999-12-31 23:59:59' AS datetime2(0))
                                ) AS dw_valid_to
                            FROM Deduped
                            WHERE rn = 1
                        )
                        SELECT
                            patient_id, cpr, x_ecpr, d_ecpr,
                            address_period_start, address_period_end, populationsansvar,
                            dw_valid_from, dw_valid_to,
                            CASE
                                WHEN dw_valid_to = CAST('9999-12-31 23:59:59' AS datetime2(0))
                                    THEN 1 ELSE 0
                            END AS dw_is_current
                        INTO {staged_rows_table}
                        FROM WithPeriods;
                        """
                    )
                    cursor.execute(f"SELECT COUNT(*) FROM {staged_rows_table}")
                    staged_count = cursor.fetchone()[0]
                    context.log.info(
                        f"Staged {staged_count} rebuilt period rows into {staged_rows_table}"
                    )

                    # Unique index UX_Ref_Patient_Address_Borger_CurrentPatient is
                    # checked per-row during MERGE; clear outgoing currents first. A version
                    # that stays current is left alone here.
                    cursor.execute(
                        f"""
                        UPDATE tgt
                        SET tgt.dw_is_current = 0,
                            tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
                        FROM [ref].[Patient_Address_To_Borger] AS tgt
                        WHERE tgt.dw_is_current = 1
                          AND tgt.patient_id IN (
                              SELECT patient_id FROM {changed_patients_table}
                          )
                          AND NOT EXISTS (
                              SELECT 1 FROM {staged_rows_table} AS src
                              WHERE src.patient_id = tgt.patient_id
                                AND src.address_period_start = tgt.address_period_start
                                AND src.dw_is_current = 1
                          )
                        """
                    )

                    cursor.execute(
                        f"""
                        CREATE TABLE {merge_out_table} (
                            action_type NVARCHAR(10) NOT NULL,
                            old_is_deleted BIT NULL,
                            new_is_deleted BIT NULL
                        );

                        MERGE INTO [ref].[Patient_Address_To_Borger] AS tgt
                        USING {staged_rows_table} AS src
                        ON tgt.patient_id = src.patient_id
                           AND tgt.address_period_start = src.address_period_start

                        WHEN NOT MATCHED BY TARGET THEN
                            INSERT (
                                patient_id, cpr, x_ecpr, d_ecpr,
                                address_period_start, address_period_end, populationsansvar,
                                dw_valid_from, dw_valid_to, dw_is_current, dw_is_deleted,
                                dw_timestamp_insert, dw_timestamp_update
                            )
                            VALUES (
                                src.patient_id, src.cpr, src.x_ecpr, src.d_ecpr,
                                src.address_period_start, src.address_period_end,
                                src.populationsansvar,
                                src.dw_valid_from, src.dw_valid_to, src.dw_is_current, 0,
                                {WRITE_TIMESTAMP_UTC},
                                {WRITE_TIMESTAMP_UTC}
                            )

                        WHEN MATCHED AND (
                            tgt.dw_valid_to <> src.dw_valid_to
                            OR ISNULL(tgt.address_period_end, '1900-01-01')
                                <> ISNULL(src.address_period_end, '1900-01-01')
                            OR ISNULL(tgt.cpr, '') <> ISNULL(src.cpr, '')
                            OR ISNULL(tgt.x_ecpr, '') <> ISNULL(src.x_ecpr, '')
                            OR ISNULL(tgt.d_ecpr, '') <> ISNULL(src.d_ecpr, '')
                            OR tgt.dw_valid_from <> src.dw_valid_from
                            OR tgt.dw_is_current <> src.dw_is_current
                            OR tgt.dw_is_deleted = 1
                            OR NOT EXISTS (
                                SELECT tgt.populationsansvar INTERSECT SELECT src.populationsansvar
                            )
                        ) THEN
                            UPDATE SET
                                cpr                 = src.cpr,
                                x_ecpr              = src.x_ecpr,
                                d_ecpr              = src.d_ecpr,
                                address_period_end  = src.address_period_end,
                                populationsansvar   = src.populationsansvar,
                                dw_valid_from        = src.dw_valid_from,
                                dw_valid_to          = src.dw_valid_to,
                                dw_is_current        = src.dw_is_current,
                                dw_is_deleted        = 0,
                                dw_timestamp_update = {WRITE_TIMESTAMP_UTC}

                        WHEN NOT MATCHED BY SOURCE
                            AND tgt.patient_id IN (SELECT patient_id FROM {changed_patients_table})
                            AND tgt.dw_is_deleted = 0
                        THEN
                            UPDATE SET
                                dw_is_deleted        = 1,
                                dw_is_current        = 0,
                                dw_valid_to          = {WRITE_TIMESTAMP_UTC},
                                dw_timestamp_update = {WRITE_TIMESTAMP_UTC}

                        OUTPUT $action, deleted.dw_is_deleted, inserted.dw_is_deleted
                        INTO {merge_out_table} (action_type, old_is_deleted, new_is_deleted);
                        """
                    )
                    merge_affected = cursor.rowcount

                    cursor.execute(
                        f"""
                        SELECT COUNT(*) FROM {merge_out_table}
                        WHERE action_type = 'UPDATE'
                          AND ISNULL(old_is_deleted, 0) = 0
                          AND new_is_deleted = 1
                        """
                    )
                    soft_deleted = cursor.fetchone()[0]

                    check_soft_delete_threshold(
                        "ref.Patient_Address_To_Borger",
                        soft_deleted,
                        context,
                        override=config.soft_delete_threshold,
                    )

                    cursor.execute(
                        f"""
                        UPDATE tgt
                        SET dw_valid_from = {HIDDEN_DATE},
                            dw_valid_to = {HIDDEN_DATE},
                            address_period_end = NULL,
                            populationsansvar = NULL,
                            dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
                        FROM [ref].[Patient_Address_To_Borger] AS tgt
                        WHERE tgt.dw_is_deleted = 1
                          AND tgt.patient_id IN (
                              SELECT patient_id FROM [fhir].[Patient]
                              WHERE address_protection = 1
                          )
                          AND (
                              tgt.dw_valid_from <> {HIDDEN_DATE}
                              OR tgt.dw_valid_to <> {HIDDEN_DATE}
                              OR tgt.address_period_end IS NOT NULL
                              OR tgt.populationsansvar IS NOT NULL
                          )
                        """
                    )
                    retired_protected_hidden = cursor.rowcount

                    # dim_Borger selects patients by these stamps, and it reads more
                    # fhir.Patient and fhir.Patient_Address columns than this table compares.
                    cursor.execute(
                        f"""
                        UPDATE tgt
                        SET dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
                        FROM [ref].[Patient_Address_To_Borger] AS tgt
                        INNER JOIN {changed_patients_table} AS changed
                            ON changed.patient_id = tgt.patient_id
                        WHERE changed.source_changed = 1
                        """
                    )
                    source_changed_rows_stamped = cursor.rowcount

                    cursor.execute(
                        """
                        SELECT CONVERT(NVARCHAR(50), MAX(ts), 121)
                        FROM (
                            SELECT MAX(last_updated) AS ts FROM [fhir].[Patient]
                            UNION ALL
                            SELECT MAX(last_updated) FROM [fhir].[Patient_Address]
                        ) combined
                        """
                    )
                    row = cursor.fetchone()
                    new_checkpoint = row[0] if row and row[0] else checkpoint

                    conn.commit()

                    if config.should_advance_checkpoint and new_checkpoint is not None:
                        dfm.set_checkpoint(
                            "ref",
                            "Patient_Address_To_Borger",
                            value=new_checkpoint,
                            mode=config.mode,
                        )

                    cursor.execute("SELECT COUNT(*) FROM [ref].[Patient_Address_To_Borger]")
                    total = cursor.fetchone()[0]
                    cursor.execute(
                        "SELECT COUNT(*) FROM [ref].[Patient_Address_To_Borger] "
                        "WHERE dw_is_current = 1 AND dw_is_deleted = 0"
                    )
                    current = cursor.fetchone()[0]

                    context.log.info(
                        f"ref.Patient_Address_To_Borger: {merge_affected} rows affected by MERGE, "
                        f"{soft_deleted} soft-deleted, {staged_count} staged, "
                        f"{retired_protected_hidden} retired versions of protected citizens "
                        f"hidden, {source_changed_rows_stamped} rows stamped for source changes, "
                        f"{current} current, {total} total. "
                        f"Checkpoint: {checkpoint} → {new_checkpoint}"
                    )

                    dfm.complete_dfm_run(
                        run_ctx.log_id,
                        checkpoint_after=new_checkpoint,
                        rows_affected=merge_affected,
                    )
                finally:
                    for table_name in temp_tables:
                        try:
                            cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
                        except Exception:
                            pass
            finally:
                cursor.close()
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return dg.MaterializeResult(
        metadata={
            "changed_patients": changed_count,
            "staged_rows": staged_count,
            "merge_affected": merge_affected,
            "soft_deleted_this_run": soft_deleted,
            "retired_protected_hidden": retired_protected_hidden,
            "source_changed_rows_stamped": source_changed_rows_stamped,
            "malformed_kommunekoder": malformed_kommunekoder,
            "threshold": get_soft_delete_threshold(
                "ref.Patient_Address_To_Borger", config.soft_delete_threshold
            ),
            "current_versions": current,
            "total_versions": total,
            "checkpoint_before": checkpoint,
            "checkpoint_after": new_checkpoint,
            "table": "ref.Patient_Address_To_Borger",
            "mode": config.mode,
            "non_overlap_method": "LEAD(address_period_start), half-open",
        }
    )
