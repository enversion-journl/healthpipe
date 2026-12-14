# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The dim.Borger version a row points at, shared by the fhir and the DWH borger keys.

The rule is ``dbo.GetBorgerSK_TVF``'s: the live version whose ``[dw_valid_from, dw_valid_to)``
holds the row's time, the newest ``dw_valid_from`` on overlap. The function itself is not
used, because it reads WITH (NOLOCK): a persisted key read from a dim_Borger version that is
rolled back afterwards would never be re-evaluated.
"""

BORGER_IDENTITY_COLUMNS = frozenset({"fhir_Patient_id", "dw_ek_Borger"})


def borger_version_apply(identity_column: str, identity: str, row_time: str) -> str:
    """``OUTER APPLY (...) AS borger_version`` with ``dw_sk_Borger`` and ``populationsansvar`` of the
    version, NULL when there is none.

    ``identity`` is the SQL expression matched against ``dim.Borger.<identity_column>``, and
    ``row_time`` the row's time as DATETIME2.
    """
    if identity_column not in BORGER_IDENTITY_COLUMNS:
        raise ValueError(f"{identity_column!r} does not identify a borger in dim.Borger")
    return f"""OUTER APPLY (
                SELECT TOP (1) d.dw_sk_Borger, d.populationsansvar
                FROM [dim].[Borger] AS d
                WHERE d.{identity_column} = {identity}
                  AND d.dw_is_deleted = 0
                  AND {row_time} >= d.dw_valid_from
                  AND {row_time} < d.dw_valid_to
                ORDER BY d.dw_valid_from DESC, d.dw_sk_Borger DESC
            ) AS borger_version"""


def populationsansvar_differs_sql(alias: str) -> str:
    """NULL-safe: the row ``alias`` and ``computed`` differ in ``populationsansvar``."""
    return (
        "NOT EXISTS (SELECT "
        f"{alias}.[populationsansvar] INTERSECT SELECT computed.[populationsansvar])"
    )


def populationsansvar_null_with_version_sql(alias: str) -> str:
    """SELECT item counting the rows ``alias`` with a version but no ``populationsansvar``."""
    return (
        f"COALESCE(SUM(CASE WHEN {alias}.[dw_sk_Borger] > 0 "
        f"AND {alias}.[populationsansvar] IS NULL THEN 1 ELSE 0 END), 0) "
        "AS [populationsansvar_null_with_version]"
    )
