# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Parameter binding of the XML unpack writer against the mssql_python driver's rules."""

from typing import Any

import pytest
from DSI.oracle.ifdb_xml import unpack_runner
from DSI.oracle.ifdb_xml.unpack_runner import TableRows

pytestmark = pytest.mark.unit


class _RecordingCursor:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.sizes: list[tuple[int, int, int]] | None = None

    def setinputsizes(self, sizes: list[tuple[int, int, int]]) -> None:
        self.sizes = sizes

    def executemany(self, sql: str, rows: list[tuple]) -> None:
        self.calls.append(("executemany", (self.sizes, rows)))
        self.sizes = None

    def execute(self, sql: str, values: tuple) -> None:
        self.calls.append(("execute", (self.sizes, values)))
        self.sizes = None


def _insert(rows: list[dict[str, Any]]) -> _RecordingCursor:
    cursor = _RecordingCursor()
    unpack_runner._insert_rows(
        cursor,
        TableRows(
            table="arc.t",
            columns=("ID", "TEXT"),
            rows=rows,
            int_columns=frozenset({"ID"}),
        ),
    )
    return cursor


def test_short_rows_are_bound_with_explicit_sizes_within_the_inline_limit():
    cursor = _insert([{"ID": 1, "TEXT": "a"}, {"ID": 2, "TEXT": ""}, {"ID": 3, "TEXT": None}])
    [(kind, (sizes, rows))] = cursor.calls
    assert kind == "executemany"
    assert sizes is not None and all(size <= 4000 for _, size, _ in sizes)
    assert rows == [(1, "a"), (2, ""), (3, None)]


def test_rows_over_the_inline_limit_are_executed_one_by_one_without_sizes():
    long_text = "x" * 4001
    cursor = _insert([{"ID": 1, "TEXT": "a"}, {"ID": 2, "TEXT": long_text}])
    assert [kind for kind, _ in cursor.calls] == ["executemany", "execute"]
    sizes, values = cursor.calls[1][1]
    assert sizes is None
    assert values == (2, long_text)
