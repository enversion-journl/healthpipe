# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Behaviour tests for arc_aktivitetsresultat_xml_ifdb against an in-memory database.

The fake connection keeps uncommitted writes per connection and applies them on
``commit()`` only (a closed connection discards them, as the server would roll
them back), so these tests see exactly what a reader would see afterwards.
They pin: checkpoint movement per mode, delete-before-insert per batch in one
committed transaction, slices bounded by the safe read point, and the failure path.
"""

import dataclasses
import re
from types import SimpleNamespace
from typing import Any

import pytest
from core.dfm_config import RunModeConfig
from DSI.oracle import ifdb_xml_archive as mod
from DSI.oracle.ifdb_xml import aktivitetsresultat_codec as codec
from DSI.oracle.ifdb_xml import unpack_runner
from DSI.oracle.ifdb_xml.aktivitetsresultat_derivations import derive_document
from DSI.oracle.ifdb_xml.aktivitetsresultat_parser import parse_aktivitetsresultat_xml
from tests.utils.xml_unpack_pages import (
    FakeDfm,
    FakeMssql,
    is_page_query,
    page_rows,
    slice_bound,
)

pytestmark = pytest.mark.unit

_ROOT = "Afdelingsydelsesresultat"


def _xml(*names: str) -> str:
    body = "".join(f"<Element><Navn>{n}</Navn><Vaerdi></Vaerdi></Element>" for n in names)
    return f"<{_ROOT}>{body}</{_ROOT}>"


class _Db:
    """Committed state of the parent and the two unpacked tables."""

    def __init__(self, parents: list[dict[str, Any]]) -> None:
        self.parents = parents
        self.headers: dict[str, dict[str, Any]] = {}
        self.elements: dict[tuple[str, int], dict[str, Any]] = {}
        self.events: list[tuple[int, str]] = []
        self.next_conn_id = 0
        # Connections with a parent read whose transaction has not ended.
        self.open_reads: set[int] = set()
        self.fail_insert_for: str | None = None
        # Called once, at the first parent lock: a concurrent archive MERGE.
        self.before_lock: Any = None
        # Called once, before the first header insert: a concurrent delta unpack.
        self.before_insert: Any = None

    def page(self, sql: str, params: tuple) -> list[dict[str, Any]]:
        return page_rows(
            self.parents,
            sql,
            params,
            lambda oid: (self.headers.get(oid) or {}).get("SRC_DW_TIMESTAMP_UPDATE"),
        )

    def select_parents(self, sql: str, params: tuple) -> list[dict[str, Any]]:
        rows = self.parents
        if "[dw_timestamp_update] <= ?" in sql:
            lower, upper = (None, params[0]) if len(params) == 1 else params
            rows = [
                p
                for p in rows
                if (lower is None or p["dw_timestamp_update"] > lower)
                and p["dw_timestamp_update"] <= upper
            ]
        ids = re.search(r"\[OBJEKT_ID\] IN \(([^)]*)\)", sql)
        if ids and "?" in ids.group(1):
            rows = [p for p in rows if p["OBJEKT_ID"] in set(params)]
        elif ids:
            wanted = set(re.findall(r"'([^']*)'", ids.group(1)))
            rows = [p for p in rows if p["OBJEKT_ID"] in wanted]
        return rows


class _Cursor:
    def __init__(self, conn: "_Conn") -> None:
        self._conn = conn
        self._rows: list[tuple] = []
        self.description: list[tuple] = []
        self._sizes: list[tuple] | None = None

    def execute(self, sql: str, params: tuple = ()) -> None:
        db = self._conn.db
        db.events.append((self._conn.id, sql.split()[0].upper()))
        if is_page_query(sql):
            db.open_reads.add(self._conn.id)
            db.events.append((self._conn.id, "SELECT"))
            cols = ["OBJEKT_ID", "XML", "MODELLERINGSNAVN", "dw_timestamp_update", "dw_is_deleted"]
            self.description = [(c,) for c in cols]
            self._rows = [tuple(p.get(c) for c in cols) for p in db.page(sql, params)]
        elif sql.startswith("SELECT [OBJEKT_ID] FROM") and "_xml]" in sql:
            self.description = [("OBJEKT_ID",)]
            self._rows = [(oid,) for oid in params if oid in db.headers]
        elif sql.startswith("SELECT [OBJEKT_ID] FROM"):
            db.open_reads.add(self._conn.id)
            self.description = [("OBJEKT_ID",)]
            self._rows = [(p["OBJEKT_ID"],) for p in db.select_parents(sql, params)]
        elif sql.startswith("SELECT [OBJEKT_ID], [XML]"):
            db.open_reads.add(self._conn.id)
            cols = ["OBJEKT_ID", "XML", "MODELLERINGSNAVN", "dw_timestamp_update", "dw_is_deleted"]
            self.description = [(c,) for c in cols]
            self._rows = [tuple(p.get(c) for c in cols) for p in db.select_parents(sql, params)]
        elif sql.startswith("SET DEADLOCK_PRIORITY"):
            pass
        elif sql.startswith("SELECT [OBJEKT_ID], [dw_timestamp_update]"):
            assert "WITH (UPDLOCK, HOLDLOCK)" in sql
            assert not db.open_reads, "a parent read is still open while the writer locks"
            if db.before_lock is not None:
                db.before_lock, hook = None, db.before_lock
                hook()
            wanted = set(params)
            self._rows = [
                (p["OBJEKT_ID"], p["dw_timestamp_update"])
                for p in db.parents
                if p["OBJEKT_ID"] in wanted
            ]
        elif sql.startswith("DELETE FROM"):
            table = "element" if "_element]" in sql else "header"
            assert not db.open_reads, "a parent read is still open while the writer deletes"
            self._conn.pending.append(("delete", table, set(params)))
        else:
            raise AssertionError(f"unexpected SQL: {sql[:80]}")

    def setinputsizes(self, sizes: list[tuple]) -> None:
        self._sizes = sizes

    def executemany(self, sql: str, rows: list[tuple]) -> None:
        db = self._conn.db
        db.events.append((self._conn.id, "INSERT"))
        assert self._sizes is not None and len(self._sizes) == len(rows[0])
        table = "element" if "_element]" in sql else "header"
        cols = re.findall(r"\[(\w+)\]", sql.split("VALUES", 1)[0])[2:-2]
        for row in rows:
            record = dict(zip(cols, row, strict=True))
            if db.fail_insert_for == record["OBJEKT_ID"]:
                raise RuntimeError("insert failed")
            if table == "header" and db.before_insert is not None:
                db.before_insert, hook = None, db.before_insert
                hook()
            deleted = {
                oid for op, tbl, payload in self._conn.pending if op == "delete" for oid in payload
            }
            if (
                table == "header"
                and record["OBJEKT_ID"] in db.headers
                and record["OBJEKT_ID"] not in deleted
            ):
                raise RuntimeError("Violation of PRIMARY KEY constraint (2627)")
            self._conn.pending.append(("insert", table, record))

    def fetchmany(self, size: int) -> list[tuple]:
        batch, self._rows = self._rows[:size], self._rows[size:]
        return batch

    def fetchall(self) -> list[tuple]:
        rows, self._rows = self._rows, []
        return rows

    def close(self) -> None:
        pass


class _Conn:
    def __init__(self, db: _Db) -> None:
        self.db = db
        self.id = db.next_conn_id
        db.next_conn_id += 1
        self.pending: list[tuple] = []

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    def commit(self) -> None:
        self.db.open_reads.discard(self.id)
        self.db.events.append((self.id, "COMMIT"))
        for op, table, payload in self.pending:
            store = self.db.headers if table == "header" else self.db.elements
            if op == "delete":
                for key in [k for k in store if (k if table == "header" else k[0]) in payload]:
                    del store[key]
            elif table == "header":
                store[payload["OBJEKT_ID"]] = payload
            else:
                store[(payload["OBJEKT_ID"], payload["ROW_SEQ"])] = payload
        self.pending.clear()

    def rollback(self) -> None:
        self.db.events.append((self.id, "ROLLBACK"))
        self.pending.clear()

    def __enter__(self) -> "_Conn":
        return self

    def __exit__(self, *_exc) -> bool:
        self.pending.clear()
        return False


def _Mssql(db: _Db) -> FakeMssql:
    return FakeMssql(db, _Conn)


_TABLE = "ifdb_aktivitetsresultat_xml"
_HISTORY = f"{_TABLE}_history"
_HISTORY_END = f"{_TABLE}_history_end"


def _Dfm() -> FakeDfm:
    return FakeDfm(_TABLE)


def _parents() -> list[dict[str, Any]]:
    """Six parents over four timestamps; the last is after the safe read point."""
    return [
        {
            "OBJEKT_ID": "1",
            "XML": _xml("A", "B"),
            "MODELLERINGSNAVN": "Model A",
            "dw_timestamp_update": "2026-01-01 00:00:00",
            "dw_is_deleted": False,
        },
        {
            "OBJEKT_ID": "2",
            "XML": None,
            "dw_timestamp_update": "2026-01-01 00:00:00",
            "dw_is_deleted": True,
        },
        {
            "OBJEKT_ID": "3",
            "XML": "  ",
            "dw_timestamp_update": "2026-01-02 00:00:00",
            "dw_is_deleted": False,
        },
        {
            "OBJEKT_ID": "4",
            "XML": _xml("C"),
            "dw_timestamp_update": "2026-01-03 00:00:00",
            "dw_is_deleted": False,
        },
        {
            "OBJEKT_ID": "5",
            "XML": _xml("D", "E", "F"),
            "dw_timestamp_update": "2026-01-03 00:00:00",
            "dw_is_deleted": False,
        },
        {
            "OBJEKT_ID": "6",
            "XML": _xml("late"),
            "dw_timestamp_update": "2026-01-06 00:00:00",
            "dw_is_deleted": False,
        },
    ]


def _slice_bound(db: _Db):
    return slice_bound(db, "arc.ifdb_aktivitetsresultat")


@pytest.fixture
def env(monkeypatch):
    db = _Db(_parents())
    dfm = _Dfm()
    monkeypatch.setattr(unpack_runner, "DfmManager", lambda *_a, **_k: dfm)
    monkeypatch.setattr(unpack_runner, "next_delta_slice_bound", _slice_bound(db))
    monkeypatch.setattr(mod, "_SLICE_MAX_ROWS", 2)
    monkeypatch.setattr(mod, "_BATCH_SIZE", 2)
    context = SimpleNamespace(
        run_id="r", log=SimpleNamespace(info=lambda *a: None, warning=lambda *a: None)
    )
    return SimpleNamespace(db=db, dfm=dfm, mssql=_Mssql(db), context=context)


def _run(env, **config) -> Any:
    return mod.run_unpack(env.context, env.mssql, RunModeConfig(**config))


def _decoded(db: _Db, objekt_id: str):
    header = db.headers[objekt_id]
    elements = [e for (oid, _), e in db.elements.items() if oid == objekt_id]
    return codec.decode(header, elements)


def test_delta_unpacks_up_to_the_safe_read_point_and_advances_per_slice(env):
    _run(env, mode="delta")

    assert env.dfm.reader_calls == [
        ("2026-01-09 00:00:00", ("arc", "ifdb_aktivitetsresultat"), None)
    ]
    assert env.dfm.set_checkpoints == [
        "2026-01-01 00:00:00",
        "2026-01-02 00:00:00",
        "2026-01-03 00:00:00",
    ]
    assert env.dfm.completed == [{"checkpoint_after": "2026-01-03 00:00:00", "rows": 5}]
    assert sorted(env.db.headers) == ["1", "2", "3", "4", "5"]
    assert _decoded(env.db, "1") == parse_aktivitetsresultat_xml(_xml("A", "B"), 1)
    assert _decoded(env.db, "2") == (None, None)
    assert _decoded(env.db, "5") == parse_aktivitetsresultat_xml(_xml("D", "E", "F"), 5)
    assert env.db.headers["2"]["dw_is_deleted"] == 1
    assert env.db.headers["4"]["SRC_DW_TIMESTAMP_UPDATE"] == "2026-01-03 00:00:00"


def _stored_derivations(db: _Db, objekt_id: str):
    header = db.headers[objekt_id]
    elements = [e for (oid, _), e in db.elements.items() if oid == objekt_id]
    return codec.decode_derivations(header, elements)


def test_derived_values_are_stored_with_the_parents_model_name(env):
    result = _run(env, mode="delta")

    rows_1, _ = parse_aktivitetsresultat_xml(_xml("A", "B"), 1)
    rows_5, _ = parse_aktivitetsresultat_xml(_xml("D", "E", "F"), 5)
    assert env.db.headers["1"]["SFI_MODEL_NAME"] == "Model A"
    assert _stored_derivations(env.db, "1") == derive_document(rows_1, "Model A")
    assert env.db.headers["5"]["SFI_MODEL_NAME"] is None
    assert _stored_derivations(env.db, "5") == derive_document(rows_5, None)
    assert _stored_derivations(env.db, "1").elements[0].sfi_code == "Model_A._fb_A"
    assert result.metadata["derivation_error_count"].value == 0


def test_a_derivation_error_is_stored_and_does_not_stop_the_unpack(env, monkeypatch):
    from DSI.oracle.ifdb_xml import aktivitetsresultat_derivations

    real = aktivitetsresultat_derivations.derive_document

    def _derive(rows, model_name):
        if rows and rows[0].element_navn == "C":
            raise ValueError("boom")
        return real(rows, model_name)

    monkeypatch.setattr(aktivitetsresultat_derivations, "derive_document", _derive)
    result = _run(env, mode="delta")

    header = env.db.headers["4"]
    assert "boom" in header["DERIVATION_ERROR"]
    assert header["HAS_VALUE_BEARING_ROWS"] is None
    assert _stored_derivations(env.db, "4") is None
    assert _decoded(env.db, "4") == parse_aktivitetsresultat_xml(_xml("C"), 4)
    assert _stored_derivations(env.db, "5") is not None
    assert result.metadata["derivation_error_count"].value == 1


def test_delta_starts_after_the_checkpoint(env):
    env.dfm.checkpoint = "2026-01-02 00:00:00"
    _run(env, mode="delta")
    assert sorted(env.db.headers) == ["4", "5"]
    assert env.dfm.set_checkpoints == ["2026-01-03 00:00:00"]


def test_full_load_ignores_the_checkpoint_and_advances_it(env):
    env.dfm.checkpoint = "2026-01-03 00:00:00"
    _run(env, mode="full_load")
    assert sorted(env.db.headers) == ["1", "2", "3", "4", "5"]
    assert env.dfm.set_checkpoints[-1] == "2026-01-03 00:00:00"


@pytest.mark.parametrize(
    "config",
    [
        {"mode": "period", "date_from": "2026-01-01"},
        {"mode": "period", "date_from": "2026-01-01", "advance_checkpoint": True},
        {"mode": "ids", "id_filter_column": "OBJEKT_ID", "id_filter_values": ["6"]},
    ],
)
def test_period_and_ids_never_move_the_checkpoint(env, config):
    _run(env, **config)
    assert env.dfm.set_checkpoints == []
    assert env.dfm.completed[0]["checkpoint_after"] is None
    assert "6" in env.db.headers


def test_each_batch_deletes_then_inserts_and_commits_on_one_connection(env):
    _run(env, mode="delta")

    by_conn: dict[int, list[str]] = {}
    for conn_id, event in env.db.events:
        if event in ("DELETE", "INSERT", "COMMIT", "ROLLBACK"):
            by_conn.setdefault(conn_id, []).append(event)
    # The read connection only commits to end its reads.
    by_conn = {conn: evs for conn, evs in by_conn.items() if "DELETE" in evs}
    batches = [ev for evs in by_conn.values() for ev in "".join(e[0] for e in evs).split("C") if ev]
    # one DELETE per table, then header + element inserts (element insert absent when empty)
    assert batches and all(re.fullmatch(r"DDI{1,2}", b) for b in batches), by_conn
    assert sum(evs.count("COMMIT") for evs in by_conn.values()) == len(batches)


def test_rerun_replaces_the_previous_rows_of_a_parent(env):
    _run(env, mode="full_load")
    env.db.parents[0]["XML"] = _xml("only")
    env.db.parents[0]["dw_timestamp_update"] = "2026-01-04 00:00:00"
    env.dfm.checkpoint = "2026-01-03 00:00:00"

    _run(env, mode="delta")

    assert [k for k in env.db.elements if k[0] == "1"] == [("1", 0)]
    assert _decoded(env.db, "1") == parse_aktivitetsresultat_xml(_xml("only"), 1)
    assert env.db.headers["1"]["SRC_DW_TIMESTAMP_UPDATE"] == "2026-01-04 00:00:00"


def test_a_failed_batch_rolls_back_fails_the_run_and_keeps_the_last_good_checkpoint(env):
    env.db.fail_insert_for = "4"

    with pytest.raises(RuntimeError, match="insert failed"):
        _run(env, mode="delta")

    assert env.dfm.failed == ["insert failed"]
    assert env.dfm.completed == []
    assert env.dfm.set_checkpoints == ["2026-01-01 00:00:00", "2026-01-02 00:00:00"]
    assert sorted(env.db.headers) == ["1", "2", "3"]
    assert any(event == "ROLLBACK" for _, event in env.db.events)


def test_delta_column_override_is_refused_for_the_watermark_modes(env):
    with pytest.raises(ValueError, match="delta_column"):
        _run(env, mode="delta", delta_column="OPDATERET_TID")


# ---------------------------------------------------------------------------
# History: the parents at or before the first delta run's seed
# ---------------------------------------------------------------------------


def _history(env, max_parents: int = 1_000) -> Any:
    return mod.run_history(env.context, env.mssql, max_parents)


def _snapshot(db: _Db) -> tuple[dict, dict]:
    return dict(db.headers), dict(db.elements)


def test_a_seeded_first_delta_run_records_the_history_end_once(env):
    env.dfm.checkpoint = None
    env.dfm.reader_checkpoints = {("fhir_server", "Aktivitetsresultat_SFI"): "2026-01-02 00:00:00"}
    _run(env, mode="delta")
    assert env.dfm.state[_HISTORY_END] == "2026-01-02 00:00:00"

    # The delta checkpoint is reset and the readers have moved on: the end stays.
    env.dfm.checkpoint = None
    env.dfm.reader_checkpoints = {("fhir_server", "Aktivitetsresultat_SFI"): "2026-01-03 00:00:00"}
    _run(env, mode="delta")
    assert env.dfm.state_writes == [(_HISTORY_END, "2026-01-02 00:00:00")]


def test_a_first_delta_run_without_reader_checkpoints_starts_at_the_safe_read_point(env):
    env.dfm.checkpoint = None
    _run(env, mode="delta")
    assert env.db.headers == {}
    assert env.dfm.state[_HISTORY_END] == "2026-01-05 00:00:00"
    assert env.dfm.set_checkpoints == ["2026-01-05 00:00:00"]


@pytest.mark.parametrize(
    ("delta_checkpoint", "complete"), [("2026-01-05 00:00:00", True), (None, False)]
)
def test_history_without_an_end_is_complete_only_when_the_delta_unpack_has_run(
    env, delta_checkpoint, complete
):
    """A delta checkpoint without a history end means the delta unpack covers everything."""
    env.dfm.checkpoint = delta_checkpoint

    result = _history(env)

    assert env.dfm.started == [_HISTORY]
    assert env.db.headers == {}
    assert env.dfm.state_writes == []
    assert env.dfm.completed == [{"checkpoint_after": None, "rows": 0}]
    assert result.metadata["complete"].value is complete


def test_history_unpacks_up_to_the_end_never_past_it_and_completes(env):
    env.dfm.state[_HISTORY_END] = "2026-01-02 00:00:00"

    result = _history(env)

    assert sorted(env.db.headers) == ["1", "2", "3"]
    assert env.dfm.state[_HISTORY] == "2026-01-02 00:00:00"
    assert result.metadata["complete"].value is True
    assert result.metadata["slice_count"].value == 2

    again = _history(env)
    assert again.metadata["parent_count"].value == 0
    assert again.metadata["complete"].value is True
    assert sorted(env.db.headers) == ["1", "2", "3"]


def test_history_resumes_from_its_own_checkpoint(env):
    env.dfm.state[_HISTORY_END] = "2026-01-03 00:00:00"
    env.dfm.state[_HISTORY] = "2026-01-01 00:00:00"

    _history(env)

    assert sorted(env.db.headers) == ["3", "4", "5"]


def test_history_stops_at_max_parents_after_a_whole_slice(env):
    env.dfm.state[_HISTORY_END] = "2026-01-03 00:00:00"

    first = _history(env, max_parents=1)

    # The first slice holds two parents with one timestamp; it is never split.
    assert sorted(env.db.headers) == ["1", "2"]
    assert env.dfm.state[_HISTORY] == "2026-01-01 00:00:00"
    assert first.metadata["complete"].value is False
    assert env.dfm.completed[-1] == {"checkpoint_after": "2026-01-01 00:00:00", "rows": 2}

    second = _history(env, max_parents=3)
    assert sorted(env.db.headers) == ["1", "2", "3", "4", "5"]
    assert second.metadata["parent_count"].value == 3
    assert _history(env).metadata["complete"].value is True


def test_history_leaves_a_parent_changed_in_flight_to_the_delta_unpack(env):
    env.dfm.state[_HISTORY_END] = "2026-01-02 00:00:00"
    newer_header = {"OBJEKT_ID": "1", "SRC_DW_TIMESTAMP_UPDATE": "2026-01-07 00:00:00"}
    newer_element = {"OBJEKT_ID": "1", "ROW_SEQ": 0}

    def _merge_and_delta_unpack() -> None:
        env.db.parents[0]["dw_timestamp_update"] = "2026-01-07 00:00:00"
        env.db.headers["1"] = newer_header
        env.db.elements[("1", 0)] = newer_element

    env.db.before_insert = _merge_and_delta_unpack
    result = _history(env)

    assert env.db.headers["1"] is newer_header
    assert [e for (oid, _), e in env.db.elements.items() if oid == "1"] == [newer_element]
    assert sorted(env.db.headers) == ["1", "2", "3"]
    assert result.metadata["dropped_changed_count"].value == 1


def test_history_writes_exactly_what_the_delta_path_writes(env, monkeypatch):
    env.dfm.state[_HISTORY_END] = "2026-01-03 00:00:00"
    _history(env)
    history_rows = _snapshot(env.db)

    delta_db = _Db(_parents())
    monkeypatch.setattr(unpack_runner, "next_delta_slice_bound", _slice_bound(delta_db))
    mod.run_unpack(env.context, _Mssql(delta_db), RunModeConfig(mode="full_load"))

    assert sorted(history_rows[0]) == ["1", "2", "3", "4", "5"]
    assert history_rows == _snapshot(delta_db)


def test_the_history_asset_takes_no_run_mode():
    """Period and ids runs belong to the delta asset; the history has no such modes."""
    import dagster as dg

    with pytest.raises(dg.DagsterInvalidConfigError, match="mode"):
        dg.materialize(
            [mod.arc_aktivitetsresultat_xml_history_ifdb],
            resources={"mssql_target_staging": object()},
            run_config={
                "ops": {"arc_aktivitetsresultat_xml_history_ifdb": {"config": {"mode": "period"}}}
            },
        )


def test_a_delta_unpack_leaves_a_parent_changed_in_flight_alone(env):
    newer_header = {"OBJEKT_ID": "1", "SRC_DW_TIMESTAMP_UPDATE": "2026-01-07 00:00:00"}

    def _concurrent_writer() -> None:
        env.db.parents[0]["dw_timestamp_update"] = "2026-01-07 00:00:00"
        env.db.headers["1"] = newer_header

    env.db.before_lock = _concurrent_writer
    _run(env, mode="delta")

    assert env.db.headers["1"] is newer_header


def test_a_value_the_columns_cannot_hold_is_marked_for_the_reader(env):
    _run(env, mode="full_load")
    assert "1" in env.db.headers
    env.db.parents[0]["XML"] = _xml("x" * 4001)

    result = mod.run_unpack(env.context, env.mssql, RunModeConfig(mode="full_load"))

    assert env.db.headers["1"]["PARSE_OUTCOME"] == "NOT_STORED"
    assert not [key for key in env.db.elements if key[0] == "1"]
    assert result.metadata["not_stored_count"].value == 1


def test_a_reset_delta_checkpoint_resumes_at_the_recorded_history_end(env):
    env.dfm.checkpoint = None
    env.dfm.state[_HISTORY_END] = "2026-01-01 00:00:00"
    env.dfm.reader_checkpoints = {("fhir_server", "Aktivitetsresultat_SFI"): "2026-01-04 00:00:00"}

    _run(env, mode="delta")

    assert env.dfm.set_checkpoints[0] == "2026-01-01 00:00:00"
    assert env.dfm.state[_HISTORY_END] == "2026-01-01 00:00:00"
    assert sorted(env.db.headers) == ["3", "4", "5"]


def test_a_batch_is_read_to_the_end_before_anything_is_locked_or_written(env):
    """No read is open on the parent table when a batch is locked and written."""
    _run(env, mode="full_load")

    assert sorted(env.db.headers) == ["1", "2", "3", "4", "5"]
    assert not env.db.open_reads


def test_a_parent_query_must_start_with_the_specs_select():
    spec = SimpleNamespace(select_parents="SELECT [OBJEKT_ID], [XML]", batch_size=10)
    with pytest.raises(ValueError, match="SELECT clause"):
        unpack_runner._read_parent_id_pages(None, spec, "SELECT * FROM t", ())


def test_lock_waits_are_bounded_and_the_pooled_connection_is_put_back():
    statements: list[str] = []
    cursor = SimpleNamespace(execute=statements.append, close=lambda: None)
    conn = SimpleNamespace(cursor=lambda: cursor)

    with pytest.raises(RuntimeError, match="inside"):
        with unpack_runner._bounded_lock_waits(conn):
            assert "SET LOCK_TIMEOUT 600000" in statements[0]
            raise RuntimeError("inside")

    assert statements[-1] == "SET DEADLOCK_PRIORITY NORMAL; SET LOCK_TIMEOUT -1"


def test_a_parent_missing_from_the_batch_read_fails_the_run():
    rows = [("1",)]
    cursor = SimpleNamespace(
        execute=lambda *_a: None,
        description=[("OBJEKT_ID",)],
        fetchall=lambda: rows,
        close=lambda: None,
    )
    conn = SimpleNamespace(cursor=lambda: cursor, commit=lambda: None)
    spec = SimpleNamespace(
        select_parents="SELECT [OBJEKT_ID]", parent_table="arc.parent", batch_size=10
    )
    with pytest.raises(RuntimeError, match="Read 1 of 2 parents"):
        unpack_runner._read_parents(conn, spec, ["1", "2"])


def test_a_parent_missing_under_the_write_lock_fails_the_run():
    cursor = SimpleNamespace(execute=lambda *_a: None, fetchall=lambda: [("1", "t")])
    guard = unpack_runner._unchanged_parents_guard("arc.parent", {"1": "t", "2": "t"}, [0])
    with pytest.raises(RuntimeError, match="1 parents of arc.parent"):
        guard(cursor, ["1", "2"])


def test_a_stopped_history_run_resumes_inside_its_slice(env):
    env.dfm.state[_HISTORY_END] = "2026-01-03 00:00:00"
    unpack_runner._process_slice(
        env.mssql, mod._spec(mod._Stats(), mod._parse_pool(1)), None, "2026-01-01 00:00:00"
    )
    assert sorted(env.db.headers) == ["1", "2"]
    lookups: list[str] = []
    real = env.db.page

    def _page(sql, params):
        rows = real(sql, params)
        lookups.extend(p["OBJEKT_ID"] for p in rows)
        return rows

    env.db.page = _page
    _history(env)

    assert "1" not in lookups and "2" not in lookups
    expected = sorted(
        p["OBJEKT_ID"] for p in env.db.parents if p["dw_timestamp_update"] <= "2026-01-03 00:00:00"
    )
    assert sorted(env.db.headers) == expected


def test_history_unpacks_everything_again_when_asked(env):
    env.dfm.state[_HISTORY_END] = "2026-01-03 00:00:00"
    unpack_runner._process_slice(
        env.mssql, mod._spec(mod._Stats(), mod._parse_pool(1)), None, "2026-01-03 00:00:00"
    )
    before = {oid: id(h) for oid, h in env.db.headers.items()}

    mod.run_history(env.context, env.mssql, 1_000, skip_unpacked=False)

    assert all(id(env.db.headers[oid]) != ref for oid, ref in before.items())


def test_pages_follow_the_timestamp_index_and_cover_one_stamp_across_pages(env):
    spec = dataclasses.replace(mod._spec(mod._Stats(), mod._parse_pool(1)), batch_size=1)
    seen: list[str] = []
    real = env.db.page

    def _page(sql, params):
        assert "WITH (INDEX([IX_arc_aktivitetsresultat_ifdb_DW_Timestamp_Update]))" in sql
        rows = real(sql, params)
        seen.extend(p["OBJEKT_ID"] for p in rows)
        return rows

    env.db.page = _page
    parents, batches = unpack_runner._process_slice(env.mssql, spec, None, "2026-01-02 00:00:00")

    assert (parents, batches) == (3, 3)
    assert seen == ["2", "1", "3"]


def test_an_index_name_must_be_a_plain_identifier():
    spec = dataclasses.replace(
        mod._spec(mod._Stats(), mod._parse_pool(1)), parent_ts_index="x]; DROP TABLE y --"
    )
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        unpack_runner._page_query(spec, 1, None, "2026-01-02 00:00:00", None, False)


def test_history_only_inserts_new_parents_without_locking_or_deleting(env):
    env.dfm.state[_HISTORY_END] = "2026-01-03 00:00:00"

    def _no_lock() -> None:
        raise AssertionError("a new parent needs no lock")

    env.db.before_lock = _no_lock
    _history(env)

    assert "DELETE" not in [event for _conn, event in env.db.events]


def test_history_replaces_a_parent_unpacked_at_an_older_version(env):
    env.dfm.state[_HISTORY_END] = "2026-01-03 00:00:00"
    _history(env)
    env.db.headers["1"] = {**env.db.headers["1"], "SRC_DW_TIMESTAMP_UPDATE": "2025-12-01 00:00:00"}

    env.dfm.state.pop(_HISTORY, None)
    _history(env)

    assert env.db.headers["1"]["SRC_DW_TIMESTAMP_UPDATE"] == "2026-01-01 00:00:00"


def test_several_writers_write_what_one_writer_writes(env, monkeypatch):
    env.dfm.state[_HISTORY_END] = "2026-01-03 00:00:00"
    mod.run_history(env.context, env.mssql, 1_000, writers=3)
    many = _snapshot(env.db)

    one_db = _Db(_parents())
    monkeypatch.setattr(unpack_runner, "next_delta_slice_bound", _slice_bound(one_db))
    env.dfm.state.pop(_HISTORY, None)
    mod.run_history(env.context, _Mssql(one_db), 1_000, writers=1)

    assert many == _snapshot(one_db)


def test_history_writers_replace_existing_parents_one_batch_at_a_time(monkeypatch):
    """Two writers that hold parent rows at once deadlock each other in SQL Server."""
    import dataclasses
    import threading
    import time

    @dataclasses.dataclass(frozen=True)
    class _Spec:
        header_table: str
        write_batch: object

    inside = [0, 0]
    counter = threading.Lock()

    def _replace(_conn, _parents, _parsed):
        with counter:
            inside[0] += 1
            inside[1] = max(inside[1], inside[0])
        time.sleep(0.05)
        with counter:
            inside[0] -= 1

    monkeypatch.setattr(unpack_runner, "_guarded", lambda spec, dropped: _Spec("h", _replace))
    monkeypatch.setattr(unpack_runner, "_parents_with_rows", lambda _conn, _table, ids: set(ids))
    spec = unpack_runner._history_writes(_Spec("h", None), [0])
    writers = [
        threading.Thread(target=spec.write_batch, args=(None, [{"OBJEKT_ID": str(n)}], [None]))
        for n in range(4)
    ]
    for writer in writers:
        writer.start()
    for writer in writers:
        writer.join()

    assert inside[1] == 1
