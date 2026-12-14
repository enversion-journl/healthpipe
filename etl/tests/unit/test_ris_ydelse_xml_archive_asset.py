# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Behaviour tests for arc_ris_ydelse_xml_ifdb against an in-memory database.

The fake connection keeps uncommitted writes per connection and applies them on
``commit()`` only (a closed connection discards them, as the server would roll
them back), so these tests see exactly what a reader would see afterwards.
They pin: checkpoint movement per mode, delete-before-insert of all three tables
per batch in one committed transaction, slices bounded by the safe read point,
and the failure path.
"""

import re
from types import SimpleNamespace
from typing import Any

import pytest
from core.dfm_config import RunModeConfig
from DSI.oracle import ifdb_ris_ydelse_xml_archive as mod
from DSI.oracle.ifdb_xml import ris_ydelse_codec as codec
from DSI.oracle.ifdb_xml import unpack_runner
from DSI.oracle.ifdb_xml.ris_ydelse_parser import extract_ris_services_from_xml
from tests.utils.xml_unpack_pages import (
    FakeDfm,
    FakeMssql,
    is_page_query,
    page_rows,
    slice_bound,
)

pytestmark = pytest.mark.unit

_TABLES = {
    "[arc].[ifdb_ris_ydelse_xml]": "header",
    "[arc].[ifdb_ris_ydelse_xml_service]": "service",
    "[arc].[ifdb_ris_ydelse_xml_service_tillaegskode]": "kode",
}


def _xml(*services: tuple[str, ...]) -> str:
    body = "".join(
        "<service>"
        + f"<kode>{codes[0]}</kode>"
        + "".join(f"<tillaegskode>{c}</tillaegskode>" for c in codes[1:])
        + "</service>"
        for codes in services
    )
    return f"<rekvisition>{body}</rekvisition>"


def _table(sql: str) -> str:
    return _TABLES[re.search(r"(\[arc\]\.\[\w+\])", sql).group(1)]


class _Db:
    """Committed state of the parent and the three unpacked tables."""

    def __init__(self, parents: list[dict[str, Any]]) -> None:
        self.parents = parents
        self.rows: dict[str, dict[tuple, dict[str, Any]]] = {t: {} for t in _TABLES.values()}
        self.events: list[tuple[int, str]] = []
        self.next_conn_id = 0
        # Connections with a parent read whose transaction has not ended.
        self.open_reads: set[int] = set()
        self.fail_insert_for: str | None = None

    def page(self, sql: str, params: tuple) -> list[dict[str, Any]]:
        return page_rows(
            self.parents,
            sql,
            params,
            lambda oid: (self.headers().get(oid) or {}).get("SRC_DW_TIMESTAMP_UPDATE"),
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

    def headers(self) -> dict[str, dict[str, Any]]:
        return {k[0]: v for k, v in self.rows["header"].items()}

    def decoded(self, objekt_id: str) -> codec.RisYdelseXml:
        return codec.decode(
            self.headers()[objekt_id],
            [r for k, r in self.rows["service"].items() if k[0] == objekt_id],
            [r for k, r in self.rows["kode"].items() if k[0] == objekt_id],
        )


_KEYS = {
    "header": ("OBJEKT_ID",),
    "service": ("OBJEKT_ID", "SERVICE_SEQ"),
    "kode": ("OBJEKT_ID", "SERVICE_SEQ", "SEQ"),
}


class _Cursor:
    def __init__(self, conn: "_Conn") -> None:
        self._conn = conn
        self._rows: list[tuple] = []
        self.description: list[tuple] = []
        self._sizes: list[tuple] | None = None

    def execute(self, sql: str, params: tuple = ()) -> None:
        db = self._conn.db
        if is_page_query(sql):
            db.open_reads.add(self._conn.id)
            db.events.append((self._conn.id, "SELECT"))
            cols = ["OBJEKT_ID", "XML", "dw_timestamp_update", "dw_is_deleted"]
            self.description = [(c,) for c in cols]
            self._rows = [tuple(p.get(c) for c in cols) for p in db.page(sql, params)]
        elif sql.startswith("SELECT [OBJEKT_ID] FROM") and "_xml]" in sql:
            self.description = [("OBJEKT_ID",)]
            self._rows = [(oid,) for oid in params if oid in db.headers()]
        elif sql.startswith("SELECT [OBJEKT_ID] FROM"):
            db.open_reads.add(self._conn.id)
            self.description = [("OBJEKT_ID",)]
            self._rows = [(p["OBJEKT_ID"],) for p in db.select_parents(sql, params)]
        elif sql.startswith("SELECT [OBJEKT_ID], [XML]"):
            db.open_reads.add(self._conn.id)
            db.events.append((self._conn.id, "SELECT"))
            cols = ["OBJEKT_ID", "XML", "dw_timestamp_update", "dw_is_deleted"]
            self.description = [(c,) for c in cols]
            self._rows = [tuple(p[c] for c in cols) for p in db.select_parents(sql, params)]
        elif sql.startswith("SET DEADLOCK_PRIORITY"):
            pass
        elif sql.startswith("SELECT [OBJEKT_ID], [dw_timestamp_update]"):
            assert "WITH (UPDLOCK, HOLDLOCK)" in sql
            assert not db.open_reads, "a parent read is still open while the writer locks"
            wanted = set(params)
            self._rows = [
                (p["OBJEKT_ID"], p["dw_timestamp_update"])
                for p in db.parents
                if p["OBJEKT_ID"] in wanted
            ]
        elif sql.startswith("DELETE FROM"):
            table = _table(sql)
            db.events.append((self._conn.id, f"DELETE {table}"))
            assert not db.open_reads, "a parent read is still open while the writer deletes"
            self._conn.pending.append(("delete", table, set(params)))
        else:
            raise AssertionError(f"unexpected SQL: {sql[:80]}")

    def setinputsizes(self, sizes: list[tuple]) -> None:
        self._sizes = sizes

    def executemany(self, sql: str, rows: list[tuple]) -> None:
        db = self._conn.db
        table = _table(sql)
        db.events.append((self._conn.id, f"INSERT {table}"))
        assert self._sizes is not None and len(self._sizes) == len(rows[0])
        cols = re.findall(r"\[(\w+)\]", sql.split("VALUES", 1)[0])[2:-2]
        for row in rows:
            record = dict(zip(cols, row, strict=True))
            if db.fail_insert_for == record["OBJEKT_ID"]:
                raise RuntimeError("insert failed")
            deleted = {
                oid for op, tbl, payload in self._conn.pending if op == "delete" for oid in payload
            }
            if (
                table == "header"
                and record["OBJEKT_ID"] in db.headers()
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
            store = self.db.rows[table]
            if op == "delete":
                for key in [k for k in store if k[0] in payload]:
                    del store[key]
            else:
                store[tuple(payload[c] for c in _KEYS[table])] = payload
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


_TABLE = "ifdb_ris_ydelse_xml"
_HISTORY_END = f"{_TABLE}_history_end"


def _Dfm() -> FakeDfm:
    return FakeDfm(_TABLE)


def _parents() -> list[dict[str, Any]]:
    """Six parents over four timestamps; the last is after the safe read point."""
    stamps = [
        "2026-01-01 00:00:00",
        "2026-01-01 00:00:00",
        "2026-01-02 00:00:00",
        "2026-01-03 00:00:00",
        "2026-01-03 00:00:00",
        "2026-01-06 00:00:00",
    ]
    xmls = [
        _xml(("UXA1", "ZZ1", "ZZ2"), ("UXA2",)),
        None,
        "<rekvisition>",
        _xml(("UXC1",)),
        _xml(("UXD1", "ZZ9"), ("UXD2", "ZZ8", "ZZ7"), ("UXD3",)),
        _xml(("LATE",)),
    ]
    return [
        {
            "OBJEKT_ID": str(i),
            "XML": xml,
            "dw_timestamp_update": stamp,
            "dw_is_deleted": i == 2,
        }
        for i, (xml, stamp) in enumerate(zip(xmls, stamps, strict=True), start=1)
    ]


def _slice_bound(db: _Db):
    return slice_bound(db, "arc.ifdb_ris_ydelse")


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


def _services(db: _Db, objekt_id: str) -> list[dict[str, Any]]:
    return db.decoded(objekt_id).services(objekt_id=objekt_id)


def test_delta_unpacks_up_to_the_safe_read_point_and_advances_per_slice(env):
    result = _run(env, mode="delta")

    assert env.dfm.reader_calls == [("2026-01-09 00:00:00", ("arc", "ifdb_ris_ydelse"), None)]
    assert env.dfm.set_checkpoints == [
        "2026-01-01 00:00:00",
        "2026-01-02 00:00:00",
        "2026-01-03 00:00:00",
    ]
    assert env.dfm.completed == [{"checkpoint_after": "2026-01-03 00:00:00", "rows": 5}]
    assert sorted(env.db.headers()) == ["1", "2", "3", "4", "5"]
    for objekt_id in ("1", "2", "3", "5"):
        xml = env.db.parents[int(objekt_id) - 1]["XML"]
        assert _services(env.db, objekt_id) == extract_ris_services_from_xml(
            xml, objekt_id=objekt_id
        )
    assert env.db.decoded("3").is_malformed is True
    assert env.db.headers()["2"]["dw_is_deleted"] == 1
    assert env.db.headers()["4"]["SRC_DW_TIMESTAMP_UPDATE"] == "2026-01-03 00:00:00"
    assert len(env.db.rows["service"]) == 2 + 1 + 3
    assert len(env.db.rows["kode"]) == 2 + 1 + 2
    meta = result.metadata
    assert (meta["parsed_count"].value, meta["no_xml_count"].value) == (3, 1)
    assert (meta["malformed_count"].value, meta["slice_count"].value) == (1, 3)


def test_delta_starts_after_the_checkpoint(env):
    env.dfm.checkpoint = "2026-01-02 00:00:00"
    _run(env, mode="delta")
    assert sorted(env.db.headers()) == ["4", "5"]
    assert env.dfm.set_checkpoints == ["2026-01-03 00:00:00"]


def test_full_load_ignores_the_checkpoint_and_advances_it(env):
    env.dfm.checkpoint = "2026-01-03 00:00:00"
    _run(env, mode="full_load")
    assert sorted(env.db.headers()) == ["1", "2", "3", "4", "5"]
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
    assert "6" in env.db.headers()


def test_each_batch_deletes_the_header_first_then_inserts_and_commits_on_one_connection(env):
    _run(env, mode="delta")

    by_conn: dict[int, list[str]] = {}
    for conn_id, event in env.db.events:
        if event != "SELECT":
            by_conn.setdefault(conn_id, []).append(event)
    # The read connection only commits to end its reads.
    by_conn = {conn: evs for conn, evs in by_conn.items() if any("DELETE" in e for e in evs)}
    batches = [
        batch
        for events in by_conn.values()
        for batch in " ".join(events).split("COMMIT")
        if batch.strip()
    ]
    assert batches
    for batch in batches:
        events = batch.split()
        deletes = [events[i + 1] for i, e in enumerate(events) if e == "DELETE"]
        assert deletes == ["header", "service", "kode"], batch
        assert events.index("INSERT") > max(i for i, e in enumerate(events) if e == "DELETE")
    assert sum(evs.count("COMMIT") for evs in by_conn.values()) == len(batches)


def test_rerun_replaces_the_previous_rows_of_a_parent(env):
    _run(env, mode="full_load")
    env.db.parents[0]["XML"] = _xml(("ONLY",))
    env.db.parents[0]["dw_timestamp_update"] = "2026-01-04 00:00:00"
    env.dfm.checkpoint = "2026-01-03 00:00:00"

    _run(env, mode="delta")

    assert [k for k in env.db.rows["service"] if k[0] == "1"] == [("1", 0)]
    assert [k for k in env.db.rows["kode"] if k[0] == "1"] == []
    assert _services(env.db, "1") == [
        {"element_nummer": 1, "primary_code": "ONLY", "tillaegskoder": []}
    ]
    assert env.db.headers()["1"]["SRC_DW_TIMESTAMP_UPDATE"] == "2026-01-04 00:00:00"


def test_a_failed_batch_rolls_back_fails_the_run_and_keeps_the_last_good_checkpoint(env):
    env.db.fail_insert_for = "4"

    with pytest.raises(RuntimeError, match="insert failed"):
        _run(env, mode="delta")

    assert env.dfm.failed == ["insert failed"]
    assert env.dfm.completed == []
    assert env.dfm.set_checkpoints == ["2026-01-01 00:00:00", "2026-01-02 00:00:00"]
    assert sorted(env.db.headers()) == ["1", "2", "3"]
    assert any(event == "ROLLBACK" for _, event in env.db.events)


def test_delta_column_override_is_refused_for_the_watermark_modes(env):
    with pytest.raises(ValueError, match="delta_column"):
        _run(env, mode="delta", delta_column="OPDATERET_TID")


def test_first_delta_run_starts_at_the_earliest_reader_checkpoint(env):
    env.dfm.checkpoint = None
    env.dfm.reader_checkpoints = {
        ("fhir_server", "Procedure_RisYdelse"): "2026-01-02 00:00:00",
        ("fhir_server", "ServiceRequest"): "2026-01-01 00:00:00",
    }
    _run(env, mode="delta")
    assert sorted(env.db.headers()) == ["3", "4", "5"]
    assert env.dfm.set_checkpoints == [
        "2026-01-01 00:00:00",
        "2026-01-02 00:00:00",
        "2026-01-03 00:00:00",
    ]


def test_first_delta_run_sets_the_seed_even_when_no_parent_follows_it(env):
    env.dfm.checkpoint = None
    seed = "2026-01-04 00:00:00"
    env.dfm.reader_checkpoints = {
        ("fhir_server", "Procedure_RisYdelse"): seed,
        ("fhir_server", "ServiceRequest"): seed,
    }
    _run(env, mode="delta")
    assert env.db.headers() == {}
    assert env.dfm.set_checkpoints == [seed]
    assert env.dfm.completed == [{"checkpoint_after": seed, "rows": 0}]


def test_first_delta_run_starts_at_the_safe_read_point_when_a_reader_has_no_checkpoint(env):
    env.dfm.checkpoint = None
    env.dfm.reader_checkpoints = {("fhir_server", "Procedure_RisYdelse"): "2026-01-02 00:00:00"}
    _run(env, mode="delta")
    assert env.db.headers() == {}
    assert env.dfm.set_checkpoints == ["2026-01-05 00:00:00"]


def test_the_seed_is_ignored_once_the_unpack_has_its_own_checkpoint(env):
    env.dfm.checkpoint = "2026-01-02 00:00:00"
    env.dfm.reader_checkpoints = {
        ("fhir_server", "Procedure_RisYdelse"): "2026-01-01 00:00:00",
        ("fhir_server", "ServiceRequest"): "2026-01-01 00:00:00",
    }
    _run(env, mode="delta")
    assert sorted(env.db.headers()) == ["4", "5"]


def test_full_load_ignores_the_reader_checkpoints(env):
    env.dfm.reader_checkpoints = {
        ("fhir_server", "Procedure_RisYdelse"): "2026-01-02 00:00:00",
        ("fhir_server", "ServiceRequest"): "2026-01-02 00:00:00",
    }
    _run(env, mode="full_load")
    assert sorted(env.db.headers()) == ["1", "2", "3", "4", "5"]


def test_history_from_the_earliest_seed_writes_exactly_what_the_delta_path_writes(env, monkeypatch):
    env.dfm.checkpoint = None
    env.dfm.reader_checkpoints = {
        ("fhir_server", "Procedure_RisYdelse"): "2026-01-03 00:00:00",
        ("fhir_server", "ServiceRequest"): "2026-01-02 00:00:00",
    }
    _run(env, mode="delta")
    assert env.dfm.state[_HISTORY_END] == "2026-01-02 00:00:00"

    result = mod.run_history(env.context, env.mssql, 1_000)
    assert result.metadata["complete"].value is True
    assert result.metadata["parent_count"].value == 3

    delta_db = _Db(_parents())
    monkeypatch.setattr(unpack_runner, "next_delta_slice_bound", _slice_bound(delta_db))
    mod.run_unpack(env.context, _Mssql(delta_db), RunModeConfig(mode="full_load"))
    assert sorted(env.db.headers()) == ["1", "2", "3", "4", "5"]
    assert env.db.rows == delta_db.rows
