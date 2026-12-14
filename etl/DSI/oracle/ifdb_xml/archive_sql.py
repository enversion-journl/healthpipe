# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Small SQL helpers shared by the XML archive codecs and the unpack runner."""

from collections.abc import Sequence
from typing import Any

from utils.sql_safety import safe_table_ref

# SQL Server parameter limit is 2100 per statement; stay well below it.
IN_LIST_CHUNK = 1000


def chunked(values: Sequence[Any], size: int = IN_LIST_CHUNK) -> list[Sequence[Any]]:
    """Split ``values`` into IN-list sized chunks."""
    return [values[i : i + size] for i in range(0, len(values), size)]


def fetch_dicts(cursor: Any, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
    """Execute ``sql`` and return every row as a dict keyed by column name."""
    cursor.execute(sql, tuple(params))
    columns = [d[0] for d in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def drop_rewritten(
    cursor: Any, header_table: str, chunk: Sequence[Any], result: dict[Any, Any]
) -> None:
    """Remove from ``result`` the parents whose header changed after it was read."""
    placeholders = ", ".join("?" * len(chunk))
    current = {
        row["OBJEKT_ID"]: row["SRC_DW_TIMESTAMP_UPDATE"]
        for row in fetch_dicts(
            cursor,
            f"SELECT [OBJEKT_ID], [SRC_DW_TIMESTAMP_UPDATE] FROM {safe_table_ref(header_table)} "
            f"WHERE [OBJEKT_ID] IN ({placeholders})",
            chunk,
        )
    }
    for objekt_id in chunk:
        entry = result.get(objekt_id)
        if entry is not None and (
            objekt_id not in current
            or current[objekt_id] != entry[0].get("SRC_DW_TIMESTAMP_UPDATE")
        ):
            del result[objekt_id]


def utf16_len(value: str) -> int:
    """Length in UTF-16 code units, the unit NVARCHAR(n) counts."""
    return len(value) + sum(1 for ch in value if ord(ch) > 0xFFFF)
