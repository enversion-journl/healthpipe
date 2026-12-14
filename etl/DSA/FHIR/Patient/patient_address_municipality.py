# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Persons whose fhir.Patient municipality is in the region while no address has one.

The EPJ Patient producer rebuilds them in delta mode. A person outside the region is not
selected; the next EPJ change rebuilds it.
"""

from DSA.SQL.ref.kommune_to_populationsansvar import REF_TABLE

_MISSING_ADDRESS_MUNICIPALITY_WHERE = f"""
    FROM [fhir].[Patient] AS p
    WHERE p.dw_is_deleted = 0
      AND p.municipality_code IN (SELECT r.kommunekode FROM {REF_TABLE} AS r)
      AND NOT EXISTS (
          SELECT 1 FROM [fhir].[Patient_Address] AS a
          WHERE a.patient_id = p.patient_id
            AND a.dw_is_deleted = 0
            AND a.municipality_code IS NOT NULL
      )
"""


def missing_address_municipality_predicate(archive_column: str, patient_column: str) -> str:
    """``archive_column`` is one of the persons' ``patient_column``."""
    return (
        f"[{archive_column}] IN (SELECT p.[{patient_column}] "
        f"{_MISSING_ADDRESS_MUNICIPALITY_WHERE})"
    )


def count_missing_address_municipality(cursor) -> int:
    """How many persons in the region have no municipality on their addresses."""
    cursor.execute(f"SELECT COUNT(*) {_MISSING_ADDRESS_MUNICIPALITY_WHERE}")
    return cursor.fetchone()[0]
