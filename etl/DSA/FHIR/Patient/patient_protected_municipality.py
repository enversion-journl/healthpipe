# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""ref.BeskyttetPatientKommune: a protected person's municipality per address period, on staging.

Written by the Patient write point after the resources are on the FHIR server. A written
person's rows are replaced: a protected person gets one row per address period, and at least
one, any other person none, so a lifted protection leaves no rows behind.
"""

import time
from collections.abc import Sequence
from datetime import datetime

import dagster as dg
from core.resources import MSSQLResource
from DSA.FHIR.Patient.patient_builder import MunicipalityPeriod
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

TABLE = "[ref].[BeskyttetPatientKommune]"

# Every protected person has rows in TABLE. One without is not stored yet, and the Patient
# producers rebuild it in delta mode.
_UNSTORED_PROTECTED_WHERE = f"""
    FROM [fhir].[Patient] AS p
    WHERE p.address_protection = 1
      AND p.dw_is_deleted = 0
      AND NOT EXISTS (SELECT 1 FROM {TABLE} AS t WHERE t.patient_id = p.patient_id)
"""


def unstored_protected_predicate(archive_column: str, patient_column: str) -> str:
    """``archive_column`` is one of the unstored protected persons' ``patient_column``."""
    return f"[{archive_column}] IN (SELECT p.[{patient_column}] {_UNSTORED_PROTECTED_WHERE})"


def count_unstored_protected(cursor) -> int:
    """How many protected persons have no rows in TABLE."""
    cursor.execute(f"SELECT COUNT(*) {_UNSTORED_PROTECTED_WHERE}")
    return cursor.fetchone()[0]


_MERGE_SQL = f"""
WITH target AS (
    SELECT * FROM {TABLE}
    WHERE patient_id IN (SELECT patient_id FROM #written_patients)
)
MERGE target WITH (HOLDLOCK) AS tgt
USING #protected_periods AS src
    ON tgt.patient_id = src.patient_id
   AND tgt.periode_start = src.periode_start
WHEN MATCHED AND NOT EXISTS (SELECT tgt.kommunekode INTERSECT SELECT src.kommunekode) THEN
    UPDATE SET
        kommunekode = src.kommunekode,
        dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
WHEN NOT MATCHED BY TARGET THEN
    INSERT (patient_id, periode_start, kommunekode, dw_timestamp_insert, dw_timestamp_update)
    VALUES (src.patient_id, src.periode_start, src.kommunekode,
            {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC})
WHEN NOT MATCHED BY SOURCE THEN
    DELETE;
"""


# A deadlock victim's transaction is rolled back in full, so storing again is safe.
DEADLOCK_ATTEMPTS = 3


def _is_deadlock(exc: Exception) -> bool:
    """SQL Server's deadlock victim (1205): mssql-python raises it as SQLSTATE 40001."""
    return getattr(exc, "driver_error", None) == "Serialization failure"


def store_protected_periods(
    mssql: MSSQLResource,
    written: Sequence[tuple[str, tuple[MunicipalityPeriod, ...] | None]],
) -> int:
    """Replace the written persons' rows with their periods (None: not protected); rows changed."""
    patient_ids = sorted({patient_id for patient_id, _ in written})
    if not patient_ids:
        return 0
    rows = sorted(
        {
            (patient_id, period.start, period.kommunekode)
            for patient_id, periods in written
            for period in periods or ()
        }
    )
    attempt = 1
    while True:
        try:
            return _replace_rows(mssql, patient_ids, rows)
        except Exception as exc:
            if not _is_deadlock(exc) or attempt == DEADLOCK_ATTEMPTS:
                raise
            dg.get_dagster_logger().warning(
                "%s: deadlock victim on attempt %d of %d; storing again",
                TABLE,
                attempt,
                DEADLOCK_ATTEMPTS,
            )
            time.sleep(attempt)
            attempt += 1


def _replace_rows(
    mssql: MSSQLResource,
    patient_ids: list[str],
    rows: list[tuple[str, datetime, str | None]],
) -> int:
    with mssql.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(
                "CREATE TABLE #written_patients (patient_id NVARCHAR(255) NOT NULL PRIMARY KEY)"
            )
            cursor.executemany(
                "INSERT INTO #written_patients (patient_id) VALUES (?)",
                [(patient_id,) for patient_id in patient_ids],
            )
            cursor.execute(
                """
                CREATE TABLE #protected_periods (
                    patient_id NVARCHAR(255) NOT NULL,
                    periode_start DATETIME2(0) NOT NULL,
                    kommunekode NVARCHAR(8) NULL,
                    PRIMARY KEY (patient_id, periode_start)
                )
                """
            )
            if rows:
                cursor.executemany(
                    "INSERT INTO #protected_periods "
                    "(patient_id, periode_start, kommunekode) VALUES (?, ?, ?)",
                    rows,
                )
            cursor.execute(_MERGE_SQL)
            changed = cursor.rowcount
            cursor.execute("DROP TABLE #protected_periods")
            cursor.execute("DROP TABLE #written_patients")
            conn.commit()
            return changed
        finally:
            cursor.close()
