# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Shared SQL CleanCode expression for the ILS agreement (``dbo.lafth``).

``clean_code_Aftale = 'AFTALE_' + lnr + '_' + aftale`` is staged by
``stg_dim_Aftale_ils`` for every agreement header and seeds ``map.Aftale``.
Every lookup against that map, and every key derived from it, must build the
key with ``sql_clean_code_aftale``.

The supplier number is trimmed and upper-cased; the agreement number also loses
its inner spaces. A NULL segment yields NULL.
"""


def sql_clean_code_aftale(lnr: str = "lnr", aftale: str = "aftale") -> str:
    """``clean_code_Aftale`` as ``map.Aftale`` holds it."""
    return (
        f"'AFTALE_' + UPPER(LTRIM(RTRIM(CAST({lnr} AS NVARCHAR(100))))) + '_'"
        f" + UPPER(LTRIM(RTRIM(REPLACE(CAST({aftale} AS NVARCHAR(100)), ' ', ''))))"
    )
