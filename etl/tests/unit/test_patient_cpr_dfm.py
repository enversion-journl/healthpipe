# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The register's producer: who is rebuilt, and where the checkpoint lands."""

import re
import sqlite3
from types import SimpleNamespace

import dagster as dg
import pytest
from core.dfm_config import RunModeConfig
from DSA.FHIR.Patient import Patient_CPR_dfm as modul
from DSA.FHIR.Patient.patient_cpr_contribution import REGISTER_TABLES
from DSA.FHIR.Patient.patient_service import RegisterWriteResult

pytestmark = pytest.mark.unit


def test_full_load_is_the_registers_live_persons():
    q = modul._changed_persons_query(None, RunModeConfig(mode="full_load"), 0)
    assert "[arc].[cpr_001_person]" in q and "[dw_is_deleted] = 0" in q
    assert "UNION" not in q


def test_delta_is_the_union_of_all_tables_including_022_on_pnrgaeld():
    q = modul._changed_persons_query("2026-09-16 22:00:00", RunModeConfig(mode="delta"), 0)
    for table, _ in REGISTER_TABLES.values():
        schema, name = table.split(".")
        assert f"[{schema}].[{name}]" in q, table
    assert "[arc].[cpr_022_historisk_personnummer]" in q
    assert "SELECT DISTINCT [pnrgaeld] AS [pnr]" in q
    assert q.count(" UNION ") == len(REGISTER_TABLES)  # one per register table, and 022 last
    assert "[dw_is_deleted] = 0" not in q  # deleted rows are changes too
    assert "> '2026-09-16 22:00:00'" in q


@pytest.mark.parametrize(
    ("mode", "pending", "selected"),
    [("delta", 1, True), ("delta", 0, False), ("ids", 1, False), ("period", 1, False)],
)
def test_only_delta_also_rebuilds_protected_persons_not_yet_stored(mode, pending, selected):
    from DSA.FHIR.Patient.Patient_IFDB_dfm import _build_patient_query

    config = RunModeConfig(
        mode=mode,
        date_from="2026-09-01",
        id_filter_column="pnr",
        id_filter_values=["x"],
    )
    queries = {
        "register": modul._changed_persons_query("2026-09-16 22:00:00", config, pending),
        "epj": _build_patient_query("2026-09-16 22:00:00", config, pending, 0, 0),
    }
    for source, query in queries.items():
        found = re.search(
            r"in\s*\(select\s+p\.\[(patient_ssn|ifdb_patient_id)\]\s+from\s+\[fhir\]\.\[patient\]"
            r".*?address_protection\s*=\s*1.*?not\s+exists.*?\[ref\]\.\[beskyttetpatientkommune\]",
            query,
            re.IGNORECASE | re.DOTALL,
        )
        assert bool(found) == selected, source


@pytest.mark.parametrize(
    ("mode", "pending", "selected"),
    [("delta", 1, True), ("delta", 0, False), ("ids", 1, False), ("period", 1, False)],
)
def test_only_epj_delta_rebuilds_persons_in_the_region_without_address_municipality(
    mode, pending, selected
):
    from DSA.FHIR.Patient.Patient_IFDB_dfm import _build_patient_query

    config = RunModeConfig(
        mode=mode,
        date_from="2026-09-01",
        id_filter_column="pnr",
        id_filter_values=["x"],
    )
    pattern = re.compile(
        r"in\s*\(select\s+p\.\[ifdb_patient_id\]\s+from\s+\[fhir\]\.\[patient\]"
        r".*?\[ref\]\.\[kommunetopopulationsansvar\].*?not\s+exists.*?"
        r"\[fhir\]\.\[patient_address\].*?municipality_code\s+is\s+not\s+null",
        re.IGNORECASE | re.DOTALL,
    )
    epj = _build_patient_query("2026-09-16 22:00:00", config, 0, pending, 0)
    # Both the CPR-deduplicated branch and the branch without CPR take the persons.
    assert len(pattern.findall(epj)) == (2 if selected else 0)
    # Register persons have the register's addresses with municipality.
    assert not pattern.search(modul._changed_persons_query("2026-09-16 22:00:00", config, 1))


def test_period_mode_limits_on_dates():
    q = modul._changed_persons_query(
        None, RunModeConfig(mode="period", date_from="2026-09-01", date_to="2026-09-02"), 0
    )
    assert ">= '2026-09-01'" in q and "DATEADD(day, 1, CAST('2026-09-02' AS DATE))" in q


class _Cursor:
    def __init__(self, numbers):
        self._numbers = list(numbers)
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append(sql)

    def fetchone(self):
        return ("2026-09-16 21:59:59",)

    def fetchmany(self, n):
        chunk, self._numbers = self._numbers[:n], self._numbers[n:]
        return [(x,) for x in chunk]

    def close(self):
        pass


class _Conn:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False


class _Mssql:
    def __init__(self, numbers):
        self.cursor = _Cursor(numbers)

    def get_connection(self):
        return _Conn(self.cursor)


class _Dfm:
    checkpoints = []

    def __init__(self, *_, **__):
        pass

    def start_dfm_run(self, *_, **__):
        return SimpleNamespace(
            log_id=1, checkpoint="2026-09-15 22:00:00", started_at="2026-09-16 21:59:59"
        )

    def safe_reader_checkpoint(self, started_at):
        return started_at

    def set_checkpoint(self, schema, table, *, value, mode):
        _Dfm.checkpoints.append((schema, table, value, mode))

    def complete_dfm_run(self, *_, **__):
        pass

    def fail_dfm_run(self, *_, **__):
        pass


def _run(monkeypatch, numbers, **config):
    _Dfm.checkpoints = []
    calls = []

    def _write(context, mssql, fhir_database, cprs, *, scope, source_name):
        calls.append((list(cprs), scope, source_name))
        return RegisterWriteResult(written=len(cprs), rebuilt=len(cprs))

    monkeypatch.setattr(modul, "DfmManager", _Dfm)
    monkeypatch.setattr(modul, "write_register_persons", _write)
    monkeypatch.setattr(modul, "BATCH_SIZE", 2)
    result = modul.fhir_server_patient_cpr_dfm(
        context=dg.build_asset_context(),
        mssql_target_staging=_Mssql(numbers),
        fhir_database=object(),
        config=modul.PatientRegisterConfig(**config),
    )
    return result, calls


def test_numbers_go_in_batches_through_the_write_point_and_checkpoint_is_start_time(monkeypatch):
    result, calls = _run(monkeypatch, ["1", "2", "3"], mode="delta")
    assert [c[0] for c in calls] == [["1", "2"], ["3"]]
    assert all(c[1] == "known" and c[2] == "cpr_register_dfm" for c in calls)
    assert result.metadata["written"] == 3 and result.metadata["batches"] == 2
    assert _Dfm.checkpoints == [("fhir_server", "Patient_CPR", "2026-09-16 21:59:59", "delta")]


def test_advance_checkpoint_false_moves_nothing(monkeypatch):
    _run(monkeypatch, ["1"], mode="full_load", scope="register", advance_checkpoint=False)
    assert _Dfm.checkpoints == []


def test_scope_is_passed_on_and_validated(monkeypatch):
    _, calls = _run(monkeypatch, ["1"], mode="full_load", scope="register")
    assert calls[0][1] == "register"
    with pytest.raises(ValueError):
        _run(monkeypatch, ["1"], scope="alle")


def test_without_changes_no_write_and_no_checkpoint(monkeypatch):
    result, calls = _run(monkeypatch, [], mode="delta")
    assert calls == [] and result.metadata["fetched"] == 0 and _Dfm.checkpoints == []


@pytest.mark.parametrize(
    ("mode", "pending", "selected"),
    [("delta", 1, True), ("delta", 0, False), ("ids", 1, False), ("period", 1, False)],
)
def test_only_epj_delta_rebuilds_persons_marked_deleted_while_the_register_uses_the_number(
    mode, pending, selected
):
    from DSA.FHIR.Patient.Patient_IFDB_dfm import _build_patient_query

    config = RunModeConfig(
        mode=mode,
        date_from="2026-09-01",
        id_filter_column="pnr",
        id_filter_values=["x"],
    )
    found = re.search(
        r"in\s*\(select\s+p\.\[ifdb_patient_id\]\s+from\s+\[fhir\]\.\[patient\]"
        r".*?dw_is_deleted\s*=\s*1.*?\[arc\]\.\[cpr_001_person\].*?status\s+in\s*\(([^)]*)\)",
        _build_patient_query("2026-09-16 22:00:00", config, 0, 0, pending),
        re.IGNORECASE | re.DOTALL,
    )
    assert bool(found) == selected
    if found:
        # A replaced, annulled or duplicate number keeps its deletion and is never selected.
        codes = {c.strip().lstrip("N") for c in found.group(1).split(",")}
        assert not {"'30'", "'50'", "'60'"} & codes
        assert "'90'" in codes  # a dead person's number is still in use


@pytest.mark.parametrize(
    ("patient_rows", "pending"),
    [
        ([("P1", "0101010001", 1)], 1),
        # A living row has the number: the deleted row's resource is gone and cannot be rebuilt.
        ([("P1", "0101010001", 1), ("P1", "0101010001", 0)], 0),
        ([("P1", "0101010001", 1), ("P2", "0202020002", 0)], 1),
    ],
)
def test_a_deleted_row_is_pending_only_when_no_living_row_has_the_number(patient_rows, pending):
    from DSA.FHIR.Patient import patient_deleted_in_register as predicate

    db = sqlite3.connect(":memory:")
    db.execute("ATTACH ':memory:' AS fhir")
    db.execute("ATTACH ':memory:' AS arc")
    db.execute(
        "CREATE TABLE fhir.Patient (ifdb_patient_id TEXT, patient_ssn TEXT, dw_is_deleted INT)"
    )
    db.execute("CREATE TABLE arc.cpr_001_person (pnr TEXT, status TEXT, dw_is_deleted INT)")
    db.executemany("INSERT INTO fhir.Patient VALUES (?, ?, ?)", patient_rows)
    db.execute("INSERT INTO arc.cpr_001_person VALUES ('0101010001', '01', 0)")
    # SQLite has no N-prefixed literals; the rest of the predicate runs as written.
    where = predicate._DELETED_IN_REGISTER_WHERE.replace("N'", "'")
    assert db.execute(f"SELECT COUNT(*) {where}").fetchone()[0] == pending
