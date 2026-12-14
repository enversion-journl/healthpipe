# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Shared SQL CleanCode expression for the ILS order header (``dbo.ordh``).

``clean_code_Ordre = 'ORDRE_' + sgh + '_' + lgr + '_' + ordre`` is minted by
``pre_stg_Ordre_ils`` and seeds ``map.Ordre``. The order lines (``dbo.ordvare``)
carry the same three columns, so a lookup from them must build its key with
``sql_clean_code_ordre``. A row that refers to an order from another ILS table
(``dbo.indkob``, ``dbo.ordvlev``) uses ``sql_clean_code_ordre_reference``, where
ordre 0 means "no order".

``clean_code_Ordrelinje = 'ORDRELINJE_' + sgh + '_' + lgr + '_' + ordre + '_' + linie``
is minted by ``pre_stg_Ordrelinje_ils`` and seeds ``map.Ordrelinje``. A row that
refers to an order line from another ILS table (``dbo.ordvlev``) uses
``sql_clean_code_ordrelinje_reference``, where ordre 0 or linie 0 means "no line".

The segments are trimmed and upper-cased. A missing sgh or lgr leaves its segment
empty rather than dropping the order; a missing order or line number yields
NULL, never the bare prefix.
"""

from DSA.SQL.common.ils_clean_code_shared import sql_norm_code

ORDRE_PREFIX = "ORDRE_"
ORDRELINJE_PREFIX = "ORDRELINJE_"

# The winning arc.ils_ordh row per clean_code_Ordre: latest sysdato, then
# pro2modified, then the latest archive update; prrowid breaks the remaining tie.
ORDH_WINNER_ORDER_BY = "sysdato DESC, pro2modified DESC, dw_timestamp_update DESC, prrowid ASC"


def sql_clean_code_ordre(sgh: str = "sgh", lgr: str = "lgr", ordre: str = "ordre") -> str:
    """``clean_code_Ordre`` as ``map.Ordre`` holds it."""
    ordre_n = sql_norm_code(ordre)
    return (
        "CASE\n"
        f"    WHEN {ordre_n} IS NOT NULL\n"
        f"    THEN '{ORDRE_PREFIX}' + UPPER(ISNULL({sql_norm_code(sgh)}, ''))"
        f" + '_' + UPPER(ISNULL({sql_norm_code(lgr)}, '')) + '_' + {ordre_n}\n"
        "    ELSE NULL\n"
        "END"
    )


def sql_clean_code_ordre_reference(sgh: str = "sgh", lgr: str = "lgr", ordre: str = "ordre") -> str:
    """``clean_code_Ordre`` of the order a row refers to; NULL when ``ordre`` is 0 (no order)."""
    return (
        "CASE\n"
        f"    WHEN {ordre} <> 0\n"
        f"    THEN {sql_clean_code_ordre(sgh, lgr, ordre)}\n"
        "END"
    )


def sql_clean_code_ordrelinje(
    sgh: str = "sgh", lgr: str = "lgr", ordre: str = "ordre", linie: str = "linie"
) -> str:
    """``clean_code_Ordrelinje`` as ``map.Ordrelinje`` holds it."""
    ordre_n = sql_norm_code(ordre)
    linie_n = sql_norm_code(linie)
    return (
        "CASE\n"
        f"    WHEN {ordre_n} IS NOT NULL AND {linie_n} IS NOT NULL\n"
        f"    THEN '{ORDRELINJE_PREFIX}' + UPPER(ISNULL({sql_norm_code(sgh)}, ''))"
        f" + '_' + UPPER(ISNULL({sql_norm_code(lgr)}, '')) + '_' + {ordre_n} + '_' + {linie_n}\n"
        "    ELSE NULL\n"
        "END"
    )


def sql_clean_code_ordrelinje_reference(
    sgh: str = "sgh", lgr: str = "lgr", ordre: str = "ordre", linie: str = "linie"
) -> str:
    """``clean_code_Ordrelinje`` a row refers to; NULL when ``ordre`` or ``linie`` is 0 (no line)."""
    return (
        "CASE\n"
        f"    WHEN {ordre} <> 0 AND {linie} <> 0\n"
        f"    THEN {sql_clean_code_ordrelinje(sgh, lgr, ordre, linie)}\n"
        "END"
    )
