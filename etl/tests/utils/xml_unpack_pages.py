# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""In-memory stand-ins for the unpack runner's database and DFM state in unit tests."""

import re
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

_TOP = re.compile(r"^SELECT TOP \((\d+)\) ")


def is_page_query(sql: str) -> bool:
    return bool(_TOP.match(sql))


def page_rows(
    parents: list[dict[str, Any]],
    sql: str,
    params: tuple,
    stored_stamp: Callable[[str], Any],
) -> list[dict[str, Any]]:
    """The rows a page query returns: its range, unpacked rows skipped, ordered, TOP n."""
    match = _TOP.match(sql)
    assert match, sql
    top = int(match.group(1))
    values = list(params)
    rows = list(parents)
    if "[p].[dw_timestamp_update] = ? AND [p].[OBJEKT_ID] < ?" in sql:
        stamp, before = values[0], values[1]
        rows = [p for p in rows if p["dw_timestamp_update"] == stamp and p["OBJEKT_ID"] < before]
    else:
        if "[p].[dw_timestamp_update] > ?" in sql:
            lower, upper = values[0], values[1]
            rows = [p for p in rows if p["dw_timestamp_update"] > lower]
        else:
            upper = values[0]
        rows = [p for p in rows if p["dw_timestamp_update"] <= upper]
    if "NOT EXISTS" in sql:
        rows = [p for p in rows if stored_stamp(p["OBJEKT_ID"]) != p["dw_timestamp_update"]]
    rows.sort(key=lambda p: p["OBJEKT_ID"], reverse=True)
    rows.sort(key=lambda p: p["dw_timestamp_update"])
    return rows[:top]


class FakeMssql:
    """Hands out the test's own connections on one in-memory database."""

    def __init__(self, db: Any, connect: Callable[[Any], Any]) -> None:
        self.db = db
        self._connect = connect

    def get_connection(self) -> Any:
        return self._connect(self.db)


class FakeDfm:
    """DFM state of one unpack: its delta checkpoint, its history rows and its readers."""

    def __init__(self, table: str, checkpoint: str | None = "2000-01-01 00:00:00") -> None:
        self.table = table
        self.history = f"{table}_history"
        self.history_end = f"{table}_history_end"
        self.checkpoint = checkpoint
        self.set_checkpoints: list[str] = []
        self.completed: list[dict[str, Any]] = []
        self.failed: list[str] = []
        self.reader_calls: list[tuple] = []
        # Checkpoints of the unpacked rows' readers, by (schema, table).
        self.reader_checkpoints: dict[tuple[str, str], str | None] = {}
        # The history rows in DFMState (dfm.<table>_history[_end]) and their writes.
        self.state: dict[str, str | None] = {}
        self.state_writes: list[tuple[str, str]] = []
        self.started: list[str] = []

    def start_dfm_run(self, schema: str, table: str, **_kwargs) -> SimpleNamespace:
        assert schema == "dfm" and table in (self.table, self.history)
        self.started.append(table)
        checkpoint = self.checkpoint if table == self.table else self.state.get(table)
        return SimpleNamespace(log_id=7, checkpoint=checkpoint, started_at="2026-01-09 00:00:00")

    def get_checkpoint(self, schema: str, table: str) -> str | None:
        if schema != "dfm":
            return self.reader_checkpoints.get((schema, table))
        if table == self.table:
            return self.checkpoint
        assert table == self.history_end
        return self.state.get(table)

    def safe_reader_checkpoint(self, started_at, *, writer=None, writer_scope=None) -> str:
        self.reader_calls.append((started_at, writer, writer_scope))
        return "2026-01-05 00:00:00"

    def set_checkpoint(self, schema: str, table: str, *, value: str, mode: str) -> None:
        assert schema == "dfm"
        if table == self.table:
            self.set_checkpoints.append(value)
        else:
            assert table in (self.history, self.history_end)
            self.state[table] = value
            self.state_writes.append((table, value))

    def complete_dfm_run(self, log_id: int, *, checkpoint_after, rows_affected) -> None:
        self.completed.append({"checkpoint_after": checkpoint_after, "rows": rows_affected})

    def fail_dfm_run(self, log_id: int, *, error_message: str) -> None:
        self.failed.append(error_message)


def slice_bound(db: Any, parent_table: str):
    """In-memory next_delta_slice_bound over ``db.parents``: never splits one timestamp value."""

    def _bound(_conn, table, lower, max_rows, ceiling=None):
        assert table == parent_table
        stamps = sorted(
            p["dw_timestamp_update"]
            for p in db.parents
            if (lower is None or p["dw_timestamp_update"] > lower)
            and (ceiling is None or p["dw_timestamp_update"] <= ceiling)
        )
        if not stamps:
            return None
        fitting = [
            t
            for i, t in enumerate(stamps)
            if i + 1 <= max_rows and (i + 1 == len(stamps) or stamps[i + 1] != t)
        ]
        return fitting[-1] if fitting else stamps[0]

    return _bound
