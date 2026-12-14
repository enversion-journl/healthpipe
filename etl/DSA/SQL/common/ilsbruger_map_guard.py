# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Guard: every staged user CleanCode must exist in map.ILSBruger.

``map.ILSBruger`` is insert-only, and a delta run does not recompute the keys of
rows it does not reload. A ``full_load`` of a fact or dimension can therefore stage
a CleanCode that ``map_ILSBruger`` has not minted yet (a user whose bruger-id moved
on since). So can a delta run that restages unchanged rows through another table's
change (an order line through its header), because stg_dim_ILSBruger's candidate
delta has not reread those rows. The staged table is checked before it is resolved,
so the run fails with the fix instead of writing ``-1``.
"""

from collections.abc import Sequence

ILSBRUGER_FULL_LOAD_HINT = (
    "Run stg_dim_ILSBruger, map_ILSBruger and dim_ILSBruger with mode=full_load, "
    "then this asset again."
)


def sql_ilsbruger_unmapped(source: str, clean_code_columns: Sequence[str]) -> str:
    """One row with, per column, the values whose CleanCode map.ILSBruger lacks.

    ``source`` is a bracket-quoted table (``[stg].[fct_Indkoeb_ils]``); the columns
    are its ``clean_code_ILSBruger_*`` columns, one LEFT JOIN of map.ILSBruger each.
    """
    counts = ",\n        ".join(
        f"SUM(CASE WHEN src.{column} IS NOT NULL AND m{i}.dw_ek_ILSBruger IS NULL "
        f"THEN 1 ELSE 0 END)"
        for i, column in enumerate(clean_code_columns)
    )
    joins = "\n    ".join(
        f"LEFT JOIN [map].[ILSBruger] m{i}\n        ON m{i}.clean_code_ILSBruger = src.{column}"
        for i, column in enumerate(clean_code_columns)
    )
    return f"""
    SELECT
        {counts}
    FROM {source} src
    {joins};
"""


def check_ilsbruger_mapped(
    cursor, asset: str, source: str, clean_code_columns: Sequence[str]
) -> None:
    """Raise ValueError when ``source`` holds a user CleanCode map.ILSBruger lacks."""
    cursor.execute(sql_ilsbruger_unmapped(source, clean_code_columns))
    counts = [count or 0 for count in cursor.fetchone()]
    unmapped = [
        f"{n} {column}" for n, column in zip(counts, clean_code_columns, strict=True) if n > 0
    ]
    if unmapped:
        raise ValueError(
            f"{asset}: {', '.join(unmapped)} user CleanCodes have no match in map.ILSBruger. "
            + ILSBRUGER_FULL_LOAD_HINT
        )
