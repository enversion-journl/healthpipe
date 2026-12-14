# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Primary-key batches for the assets that re-evaluate keys in place: the fhir dw-keys and the
DWH borger keys."""

from collections.abc import Sequence
from typing import Any

BATCH_ROWS = 250_000

CANDIDATES = "#candidates"


def candidates_table_sql(qualified_table: str, primary_keys: Sequence[str]) -> str:
    """Create an empty ``#candidates`` with the table's primary-key columns.

    Run without parameters: a temp table created inside a parameterised batch (executed via
    sp_executesql) is dropped when that batch ends.
    """
    selected = ", ".join(f"f.[{c}]" for c in primary_keys)
    columns = ", ".join(f"[{c}]" for c in primary_keys)
    return f"""
        SET NOCOUNT ON;
        DROP TABLE IF EXISTS {CANDIDATES};
        SELECT TOP (0) {selected} INTO {CANDIDATES} FROM {qualified_table} AS f;
        CREATE UNIQUE CLUSTERED INDEX [IX_candidates] ON {CANDIDATES} ({columns});
    """


def batch_bound_sql(source: str, primary_key: str) -> str:
    """Upper bound on ``primary_key`` of the next batch in ``source`` after ``?``; NULL when
    nothing is left."""
    return f"""
        SELECT MAX(b.[{primary_key}]) FROM (
            SELECT TOP ({BATCH_ROWS}) s.[{primary_key}] FROM {source} AS s
            WHERE (? IS NULL OR s.[{primary_key}] > ?)
            ORDER BY s.[{primary_key}]
        ) AS b
    """


def watermark_sql(qualified_table: str) -> str:
    """The table's ``MAX(dw_timestamp_update)`` in the checkpoint's text form."""
    return f"SELECT CONVERT(NVARCHAR(50), MAX(dw_timestamp_update), 121) FROM {qualified_table}"


def fill_candidates(
    cursor: Any,
    conn: Any,
    qualified_table: str,
    primary_keys: Sequence[str],
    fill_sql: str,
    params: Sequence[Any],
) -> int:
    """Create ``#candidates``, fill it with ``fill_sql`` and return its row count."""
    cursor.execute(candidates_table_sql(qualified_table, primary_keys))
    conn.commit()
    cursor.execute(fill_sql, list(params))
    count = int(cursor.fetchone()[0])
    conn.commit()
    return count


def run_batches(cursor: Any, conn: Any, bound_sql: str, update_sql: str) -> tuple[int, int]:
    """Run ``update_sql`` on each ``(lower, upper]`` batch ``bound_sql`` finds; returns
    (rows written, batches)."""
    lower: Any = None
    written = batches = 0
    while True:
        cursor.execute(bound_sql, (lower, lower))
        row = cursor.fetchone()
        upper = row[0] if row else None
        if upper is None:
            return written, batches
        cursor.execute(update_sql, (lower, lower, upper))
        written += int(cursor.fetchone()[0] or 0)
        conn.commit()
        batches += 1
        lower = upper
