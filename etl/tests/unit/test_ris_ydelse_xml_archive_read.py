# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The RIS builders read the unpacked XML from the archive instead of parsing it.

The archive answers the parser calls exactly as the parser does, so swapping the
source must leave everything downstream untouched: the Procedure and
ServiceRequest builders produce identical resources and identical log lines,
and reconcile picks the same parents. A missing or stale unpack fails the run
instead of being parsed inline, and a delta read never passes the unpack
checkpoint.
"""

from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest
from core.dfm_config import RunModeConfig
from DSA.FHIR.Procedure import Procedure_IFDB_RisYdelse_dfm as proc_mod
from DSA.FHIR.ServiceRequest import ServiceRequest_IFDB_dfm as sr_mod
from DSA.FHIR.utils.ifdb import ris_ydelse_archive as archive
from DSA.FHIR.utils.ifdb.xml_archive_guard import XmlArchiveNotReadyError, capped_read_bound
from DSA.FHIR.utils.ifdb.xml_child_reconcile import ris_parent_oids_for_reconcile
from DSI.oracle.ifdb_xml import ris_ydelse_codec as codec
from DSI.oracle.ifdb_xml.read_switch import READ_SCOPE
from tests.unit.test_ris_ydelse_lossless import _full_row
from tests.unit.test_ris_ydelse_xml_codec import CORPUS, db_round_trip

pytestmark = pytest.mark.unit

_TS = datetime(2026, 8, 11, 5, 0, 0)
_STATES = ("FINAL_REPORT", "MODIFIED_REPORT", "BOOKED", None)
# The one requester SHAK code the corpus carries, so the requester lookup is exercised.
_SHAK_TO_SOR = {"4202041": "999000111"}


def _rows(without_patient: bool = False) -> list[dict[str, Any]]:
    """One RIS row per corpus XML, cycling STATE and SLETTET (plus one without patient)."""
    rows = [
        _full_row(
            OBJEKT_ID=f"{1000 + idx}",
            XML=xml,
            STATE=_STATES[idx % len(_STATES)],
            SLETTET=idx % 5 == 0,
            dw_timestamp_update=_TS,
        )
        for idx, (_label, xml) in enumerate(CORPUS)
    ]
    if without_patient:
        rows.append(_full_row(OBJEKT_ID="2000", PATIENT_ID=None, dw_timestamp_update=_TS))
    return rows


def _records(rows: list[dict[str, Any]]) -> list[codec.RisYdelseXml]:
    return [db_round_trip(row["OBJEKT_ID"], row["XML"], seed=i) for i, row in enumerate(rows)]


class _Ctx:
    """Context that records every log line, so log parity is checked too."""

    def __init__(self) -> None:
        self.lines: list[tuple[str, tuple]] = []
        self.log = SimpleNamespace(
            info=lambda *a, **_k: self.lines.append(("info", a)),
            warning=lambda *a, **_k: self.lines.append(("warning", a)),
        )


def _json(resources: list[Any]) -> list[str]:
    return [r.json() for r in resources]


# ---------------------------------------------------------------------------
# Builder parity: archive path == inline path
# ---------------------------------------------------------------------------


def test_procedures_and_logs_identical_to_the_inline_parse():
    rows = _rows()
    inline_ctx, archive_ctx = _Ctx(), _Ctx()
    inline_skipped: dict[str, int] = {}
    archive_skipped: dict[str, int] = {}

    inline = proc_mod._transform_ris_ydelse_to_fhir(rows, inline_ctx, skipped_total=inline_skipped)
    from_archive = proc_mod._transform_ris_ydelse_to_fhir(
        rows, archive_ctx, skipped_total=archive_skipped, ris_xml=_records(rows)
    )

    assert inline, "the corpus produced no Procedures, so the parity below proves nothing"
    assert _json(from_archive) == _json(inline)
    assert archive_ctx.lines == inline_ctx.lines
    assert any(level == "warning" for level, _ in inline_ctx.lines)
    assert archive_skipped == inline_skipped


@pytest.mark.parametrize(("label", "xml"), CORPUS, ids=[label for label, _ in CORPUS])
def test_procedure_strict_mode_identical_to_the_inline_parse(label, xml):
    row = _full_row(OBJEKT_ID="77", XML=xml)

    def _outcome(**kwargs: Any) -> tuple:
        try:
            procs = proc_mod._transform_ris_ydelse_to_fhir(
                [row], _Ctx(), strict_source_validation=True, **kwargs
            )
        except ValueError as exc:
            return ("raise", str(exc))
        return ("ok", _json(procs))

    assert _outcome(ris_xml=_records([row])) == _outcome()


def test_service_requests_conditions_and_logs_identical_to_the_inline_parse():
    rows = _rows(without_patient=True)
    inline_ctx, archive_ctx = _Ctx(), _Ctx()

    inline_requests, inline_conditions = sr_mod._transform_ris_ydelse_to_service_requests(
        rows, inline_ctx, shak_to_sor=_SHAK_TO_SOR
    )
    requests, conditions = sr_mod._transform_ris_ydelse_to_service_requests(
        rows, archive_ctx, ris_xml=_records(rows), shak_to_sor=_SHAK_TO_SOR
    )

    assert len(inline_requests) >= len(rows) - 1
    assert any(request.requester for request in inline_requests)
    assert inline_conditions
    assert _json(requests) == _json(inline_requests)
    assert _json(conditions) == _json(inline_conditions)
    assert archive_ctx.lines == inline_ctx.lines
    assert sum(level == "warning" for level, _ in inline_ctx.lines) >= 4


def test_reconcile_picks_the_same_parents():
    rows = _rows()
    malformed = [record.is_malformed for record in _records(rows)]
    expected = ris_parent_oids_for_reconcile(rows)
    assert any(malformed)
    assert ris_parent_oids_for_reconcile(rows, malformed) == expected


@pytest.mark.parametrize(
    "transform",
    [
        lambda rows, recs: proc_mod._transform_ris_ydelse_to_fhir(rows, _Ctx(), ris_xml=recs),
        lambda rows, recs: sr_mod._transform_ris_ydelse_to_service_requests(
            rows, _Ctx(), ris_xml=recs, shak_to_sor={}
        ),
        lambda rows, recs: ris_parent_oids_for_reconcile(rows, [r.is_malformed for r in recs]),
    ],
)
def test_record_count_must_match_the_rows(transform):
    rows = _rows()[:3]
    with pytest.raises(ValueError, match="for 3 rows"):
        transform(rows, _records(rows)[:2])


# ---------------------------------------------------------------------------
# Loader guard
# ---------------------------------------------------------------------------


class _Mssql:
    def get_connection(self) -> Any:
        return _ConnCtx()


class _ConnCtx:
    def __enter__(self) -> object:
        return object()

    def __exit__(self, *_exc) -> bool:
        return False


def _install_archive(monkeypatch, rows: list[dict[str, Any]], **header_overrides: Any) -> dict:
    """Archive content for ``rows`` as ``load_unpacked`` returns it; the parser is then barred."""
    stored: dict[Any, tuple] = {}
    for row in rows:
        header, services, koder = codec.encode(codec.unpack_ris_xml(row["OBJEKT_ID"], row["XML"]))
        header.update(SRC_DW_TIMESTAMP_UPDATE=row["dw_timestamp_update"], dw_is_deleted=False)
        header.update(header_overrides)
        stored[row["OBJEKT_ID"]] = (header, services, koder)
    monkeypatch.setattr(
        codec,
        "load_unpacked",
        lambda _conn, ids: {i: stored[i] for i in ids if i in stored},
    )
    for name in ("extract_ris_services_from_xml", "extract_ris_row_fields"):
        monkeypatch.setattr(codec, name, _no_inline_parse)
    return stored


def _no_inline_parse(*_a: Any, **_k: Any) -> None:
    raise AssertionError("the archive path must not parse XML")


def test_loader_returns_records_that_answer_like_the_parser(monkeypatch):
    rows = _rows()
    expected = _records(rows)
    _install_archive(monkeypatch, rows)

    loaded = archive.load_ris_xml_from_archive(rows, _Mssql())

    assert loaded == expected
    assert archive.load_ris_xml_from_archive([], _Mssql()) == []


def test_loader_accepts_a_timestamp_read_back_as_text(monkeypatch):
    rows = _rows()[:2]
    _install_archive(monkeypatch, rows, SRC_DW_TIMESTAMP_UPDATE=_TS.isoformat(sep=" "))
    assert len(archive.load_ris_xml_from_archive(rows, _Mssql())) == 2


def test_guard_raises_on_missing_header(monkeypatch):
    rows = _rows()[:4]
    _install_archive(monkeypatch, rows[:2])
    with pytest.raises(XmlArchiveNotReadyError, match=r"2 RIS-ydelse row\(s\) have no unpacked"):
        archive.load_ris_xml_from_archive(rows, _Mssql())


def test_guard_requires_a_header_for_rows_without_xml(monkeypatch):
    rows = [_full_row(OBJEKT_ID="5", XML=None, dw_timestamp_update=_TS)]
    _install_archive(monkeypatch, [])
    with pytest.raises(XmlArchiveNotReadyError, match="arc_ris_ydelse_xml_ifdb"):
        archive.load_ris_xml_from_archive(rows, _Mssql())


def test_guard_raises_on_stale_header(monkeypatch):
    rows = _rows()[:3]
    _install_archive(monkeypatch, rows, SRC_DW_TIMESTAMP_UPDATE=datetime(2026, 8, 10))
    with pytest.raises(XmlArchiveNotReadyError, match="stale"):
        archive.load_ris_xml_from_archive(rows, _Mssql())


# ---------------------------------------------------------------------------
# Delta cap
# ---------------------------------------------------------------------------


class _Dfm:
    def __init__(self, unpack_checkpoint: str | None) -> None:
        self.unpack_checkpoint = unpack_checkpoint
        self.checkpoint_reads: list[tuple] = []
        self.reader_bounds: list[Any] = []
        self.set_checkpoints: list[tuple] = []
        self.completed: list[Any] = []
        self.failed: list[str] = []

    def get_checkpoint(self, schema: str, table: str, *, scope: str = "staging") -> str | None:
        if scope == READ_SCOPE:
            return "1"
        self.checkpoint_reads.append((schema, table))
        return self.unpack_checkpoint

    def start_dfm_run(self, *_a: Any, **_k: Any) -> SimpleNamespace:
        return SimpleNamespace(
            log_id=1, checkpoint="2026-01-01 00:00:00", started_at="2026-01-09 00:00:00"
        )

    def safe_reader_checkpoint(self, read_bound: Any) -> Any:
        self.reader_bounds.append(read_bound)
        return read_bound

    def set_checkpoint(self, schema: str, table: str, *, value: str, mode: str) -> None:
        self.set_checkpoints.append((schema, table, value))

    def complete_dfm_run(self, _log_id: int, *, checkpoint_after: Any, rows_affected: int) -> None:
        self.completed.append(checkpoint_after)

    def fail_dfm_run(self, _log_id: int, *, error_message: str) -> None:
        self.failed.append(error_message)


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        ({"mode": "delta"}, "2026-01-04 00:00:00"),
        ({"mode": "delta", "lookback_days": 2}, "2026-01-04 00:00:00"),
        ({"mode": "delta", "delta_column": "OPDATERET_TID"}, None),
        ({"mode": "full_load"}, None),
        ({"mode": "period", "date_from": "2026-01-01"}, None),
    ],
)
def test_unpack_bound_applies_to_delta_on_the_archive_column(config, expected):
    dfm = _Dfm("2026-01-04 00:00:00")
    assert archive.ris_xml_unpack_bound(dfm, RunModeConfig(**config)) == expected
    assert dfm.checkpoint_reads == ([("dfm", "ifdb_ris_ydelse_xml")] if expected else [])


def test_delta_without_an_unpack_checkpoint_fails():
    with pytest.raises(RuntimeError, match="arc_ris_ydelse_xml_ifdb has no checkpoint"):
        archive.ris_xml_unpack_bound(_Dfm(None), RunModeConfig(mode="delta"))


@pytest.mark.parametrize(
    ("started_at", "bound", "expected"),
    [
        ("2026-01-09 00:00:00", None, None),
        ("2026-01-09 00:00:00", "2026-01-04 00:00:00.1234567"[:26], "2026-01-04 00:00:00.123456"),
        ("2026-01-03 00:00:00", "2026-01-04 00:00:00", "2026-01-03 00:00:00"),
        (None, "2026-01-04 00:00:00", "2026-01-04 00:00:00"),
    ],
)
def test_read_bound_is_the_earlier_of_start_and_unpack(started_at, bound, expected):
    assert capped_read_bound(started_at, bound) == expected


class _Cursor:
    def __init__(self, rows: list[dict[str, Any]], queries: list[str]) -> None:
        self._rows = [tuple(r.values()) for r in rows]
        self.description = [(c,) for c in rows[0]]
        self._queries = queries

    def execute(self, query: str) -> None:
        self._queries.append(query)

    def fetchmany(self, size: int) -> list[tuple]:
        batch, self._rows = self._rows[:size], self._rows[size:]
        return batch

    def close(self) -> None:
        pass


class _ReadMssql:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.queries: list[str] = []

    def get_connection(self) -> Any:
        mssql = self

        class _Conn:
            def __enter__(self) -> Any:
                return SimpleNamespace(cursor=lambda: _Cursor(mssql.rows, mssql.queries))

            def __exit__(self, *_exc) -> bool:
                return False

        return _Conn()


def _undecorated(asset: Any) -> Any:
    compute = asset.op.compute_fn
    return getattr(compute, "decorated_fn", compute)


def _context() -> SimpleNamespace:
    return SimpleNamespace(run_id="r", log=SimpleNamespace(info=print, warning=print))


@pytest.mark.parametrize(
    ("config", "unpack", "read_bound", "query_bound"),
    [
        ({"mode": "delta"}, "2026-01-04 00:00:00", "2026-01-04 00:00:00", True),
        ({"mode": "full_load"}, "2026-01-04 00:00:00", "2026-01-09 00:00:00", False),
    ],
)
def test_procedure_asset_reads_the_archive_and_caps_its_window(
    monkeypatch, config, unpack, read_bound, query_bound
):
    rows = _rows()[:6]
    records = _records(rows)
    dfm = _Dfm(unpack)
    mssql = _ReadMssql(rows)
    seen: dict[str, Any] = {}
    monkeypatch.setattr(proc_mod, "DfmManager", lambda *_a, **_k: dfm)
    monkeypatch.setattr(proc_mod, "build_patient_cpr_fallback", lambda *_a: None)
    monkeypatch.setattr(proc_mod, "_post_ris_ydelse_to_fhir", lambda **_k: None)
    monkeypatch.setattr(
        proc_mod, "load_ris_xml_from_archive", lambda batch, m: seen.setdefault("load", records)
    )
    monkeypatch.setattr(
        proc_mod, "reconcile_ris_xml_children", lambda **kw: seen.setdefault("reconcile", kw)
    )
    real_transform = proc_mod._transform_ris_ydelse_to_fhir

    def _transform(batch, context, **kwargs):
        seen["ris_xml"] = kwargs["ris_xml"]
        return real_transform(batch, context, **kwargs)

    monkeypatch.setattr(proc_mod, "_transform_ris_ydelse_to_fhir", _transform)

    _undecorated(proc_mod.fhir_server_procedure_ris_ydelse_dfm)(
        _context(), mssql, None, RunModeConfig(**config)
    )

    assert seen["ris_xml"] is records
    assert seen["reconcile"]["malformed"] == [r.is_malformed for r in records]
    assert (f"<= '{unpack}'" in mssql.queries[0]) is query_bound
    assert dfm.reader_bounds == [read_bound]
    assert dfm.set_checkpoints == [("fhir_server", "Procedure_RisYdelse", read_bound)]


def test_procedure_asset_delta_without_unpack_checkpoint_fails_before_reading(monkeypatch):
    dfm = _Dfm(None)
    mssql = _ReadMssql(_rows()[:1])
    monkeypatch.setattr(proc_mod, "DfmManager", lambda *_a, **_k: dfm)
    monkeypatch.setattr(proc_mod, "build_patient_cpr_fallback", lambda *_a: None)
    with pytest.raises(RuntimeError, match="no checkpoint"):
        _undecorated(proc_mod.fhir_server_procedure_ris_ydelse_dfm)(
            _context(), mssql, None, RunModeConfig(mode="delta")
        )
    assert mssql.queries == []
    assert dfm.failed


def test_service_request_asset_caps_the_ris_stream_and_the_shared_checkpoint(monkeypatch):
    dfm = _Dfm("2026-01-04 00:00:00")
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(sr_mod, "DfmManager", lambda *_a, **_k: dfm)
    monkeypatch.setattr(sr_mod, "build_patient_cpr_fallback", lambda *_a: None)
    monkeypatch.setattr(sr_mod, "_load_shak_to_sor", lambda *_a: _SHAK_TO_SOR)

    def _stream(_ctx, _mssql, table, checkpoint, config, process_batch, label, **kwargs):
        calls.append({"table": table, **kwargs})
        return 1, 1, 0, 1

    monkeypatch.setattr(sr_mod, "_stream_archive_batches", _stream)

    _undecorated(sr_mod.fhir_server_service_request_dfm)(
        _context(), None, None, RunModeConfig(mode="delta")
    )

    assert calls == [
        {"table": "arc.ifdb_henvisning"},
        {"table": "arc.ifdb_ris_ydelse", "delta_upper_bound": "2026-01-04 00:00:00"},
    ]
    assert dfm.reader_bounds == ["2026-01-04 00:00:00"]
    assert dfm.set_checkpoints == [("fhir_server", "ServiceRequest", "2026-01-04 00:00:00")]


def test_service_request_stream_puts_the_bound_in_the_query():
    mssql = _ReadMssql(_rows()[:1])
    sr_mod._stream_archive_batches(
        _context(),
        mssql,
        "arc.ifdb_ris_ydelse",
        "2026-01-01 00:00:00",
        RunModeConfig(mode="delta"),
        lambda batch: (0, 0),
        label="ris_ydelse",
        delta_upper_bound="2026-01-04 00:00:00",
    )
    assert "<= '2026-01-04 00:00:00'" in mssql.queries[0]


def test_both_assets_depend_on_the_unpack_asset():
    for asset in (
        proc_mod.fhir_server_procedure_ris_ydelse_dfm,
        sr_mod.fhir_server_service_request_dfm,
    ):
        deps = {key.to_user_string() for key in asset.dependency_keys}
        assert "arc_ris_ydelse_xml_ifdb" in deps


def test_service_request_batch_builds_from_the_archive_without_parsing(monkeypatch):
    """With the parser barred, a RIS batch still gives the inline path's resources."""
    rows = _rows(without_patient=True)
    expected = sr_mod._transform_ris_ydelse_to_service_requests(
        rows, _Ctx(), shak_to_sor=_SHAK_TO_SOR
    )
    _install_archive(monkeypatch, rows)
    posted: dict[str, Any] = {}

    def _post(**kwargs: Any) -> Any:
        posted.update(kwargs)
        return SimpleNamespace(metadata={})

    monkeypatch.setattr(sr_mod, "_post_service_requests_to_fhir", _post)
    monkeypatch.setattr(sr_mod, "_read_result_int", lambda *_a: 0)

    sr_mod._process_ris_batch(
        _Ctx(), rows, _Mssql(), None, None, _SHAK_TO_SOR, read_xml_from_archive=True
    )

    assert _json(posted["service_requests"]) == _json(expected[0])
    assert _json(posted["referral_conditions"]) == _json(expected[1])


def test_procedure_asset_builds_from_the_archive_without_parsing(monkeypatch):
    """With the parser barred, the asset still posts the inline path's Procedures."""
    rows = _rows()[:8]
    expected = proc_mod._transform_ris_ydelse_to_fhir(rows, _Ctx())
    _install_archive(monkeypatch, rows)
    posted: list[Any] = []
    monkeypatch.setattr(proc_mod, "DfmManager", lambda *_a, **_k: _Dfm("2026-01-04 00:00:00"))
    monkeypatch.setattr(proc_mod, "build_patient_cpr_fallback", lambda *_a: None)
    monkeypatch.setattr(
        proc_mod, "_post_ris_ydelse_to_fhir", lambda **kw: posted.extend(kw["procedures"])
    )
    monkeypatch.setattr(proc_mod, "reconcile_ris_xml_children", lambda **_kw: 0)
    mssql = _ReadMssql(rows)

    _undecorated(proc_mod.fhir_server_procedure_ris_ydelse_dfm)(
        _context(), mssql, None, RunModeConfig(mode="delta")
    )

    assert _json(posted) == _json(expected)
