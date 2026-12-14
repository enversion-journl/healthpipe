# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Persons marked deleted on fhir.Patient whose number the CPR register still uses.

The EPJ Patient producer rebuilds them in delta mode, and the builder then clears EPJ's marker
because the register's status says the number is in use. A person no rebuild can clear stays
selected until EPJ or CPR changes. A deleted row whose number a living row also has is not
selected: its resource is gone from the FHIR server, so no rebuild can clear it.
"""

from utils.fhir.cpr_status import CPR_STATUS_NUMBER_IN_USE
from utils.sql_safety import sql_nliteral

_IN_USE = ", ".join(sql_nliteral(code) for code in sorted(CPR_STATUS_NUMBER_IN_USE))

_DELETED_IN_REGISTER_WHERE = f"""
    FROM [fhir].[Patient] AS p
    WHERE p.dw_is_deleted = 1
      AND NOT EXISTS (
          SELECT 1 FROM [fhir].[Patient] AS l
          WHERE l.patient_ssn = p.patient_ssn
            AND l.dw_is_deleted = 0
      )
      AND EXISTS (
          SELECT 1 FROM [arc].[cpr_001_person] AS c
          WHERE c.pnr = p.patient_ssn
            AND c.dw_is_deleted = 0
            AND c.status IN ({_IN_USE})
      )
"""


def deleted_in_register_predicate(archive_column: str, patient_column: str) -> str:
    """``archive_column`` is one of the persons' ``patient_column``."""
    return f"[{archive_column}] IN (SELECT p.[{patient_column}] {_DELETED_IN_REGISTER_WHERE})"


def count_deleted_in_register(cursor) -> int:
    """How many persons are marked deleted while the register uses their number."""
    cursor.execute(f"SELECT COUNT(*) {_DELETED_IN_REGISTER_WHERE}")
    return cursor.fetchone()[0]
