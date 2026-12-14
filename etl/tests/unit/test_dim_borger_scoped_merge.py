# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for dim_Borger's scoped-target MERGE and lookback window.

The nightly measurement (2026-08-26) showed the previous full-table MERGE
spending 138 minutes on ~30k changed patients in a 2.0M-row dim: the NOT
MATCHED BY SOURCE branch forced a full outer scan with per-row correlated
IN probes. The rewrite scopes the MERGE target to
(sk IN source) OR (ek IN changed entity keys) — provably the same row set
per branch — and materializes the source/ek sets in indexed temp tables.

These tests assert the SQL statement sequence, the scoping constructs, the
unchanged NMBS bookkeeping, and the lookback_days checkpoint arithmetic.
"""

import re
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from core.dfm_config import RunModeConfig
from DSA.SQL.ref.kommune_to_populationsansvar import kommunekode_key_sql

pytestmark = pytest.mark.unit


class FakeLog:
    def __init__(self):
        self.infos: list[str] = []

    def info(self, msg):
        self.infos.append(str(msg))

    def warning(self, msg):
        pass


class FakeContext:
    def __init__(self):
        self.log = FakeLog()
        self.run_id = "testrun123"


class FakeDfm:
    def __init__(self, resource, context):
        self.checkpoints_set: list[tuple] = []
        self.completed: list[tuple] = []
        self.failed: list[tuple] = []
        FakeDfm.last = self

    def start_dfm_run(self, layer, table, dagster_run_id, mode):
        return SimpleNamespace(checkpoint="2026-08-25 09:22:47", log_id=7)

    def complete_dfm_run(self, log_id, checkpoint_after=None, rows_affected=None):
        self.completed.append((log_id, checkpoint_after, rows_affected))

    def fail_dfm_run(self, log_id, error_message=None):
        self.failed.append((log_id, error_message))

    def set_checkpoint(self, schema, table, value, mode):
        self.checkpoints_set.append((schema, table, value, mode))


class FakeCursor:
    """Routes fetchone() answers by inspecting the last executed SQL."""

    changed_patients = 30_000

    def __init__(self, executed: list[str]):
        self.executed = executed
        self._last = ""
        self.rowcount = 42

    def execute(self, sql, params=None):
        self._last = sql
        self.executed.append(sql)

    def fetchone(self):
        s = self._last
        if "COUNT(*)" in s and "changed_patients" in s:
            return (self.changed_patients,)
        if "COUNT(*)" in s and "merge_out" in s:
            return (0,)
        if "MAX(ts)" in s:
            return ("2026-08-26 04:37:04",)
        if "COUNT(*)" in s and "kommunekode" in s:
            return (0,)
        if "COUNT(*)" in s and "[dim].[Borger]" in s:
            return (1_999_685,)
        return (0,)

    def close(self):
        pass


class FakeConn:
    def __init__(self, executed):
        self._executed = executed

    def cursor(self):
        return FakeCursor(self._executed)

    def commit(self):
        pass


class FakeResource:
    def __init__(self, executed):
        self._executed = executed

    @contextmanager
    def get_connection(self, timeout: int = 0):
        yield FakeConn(self._executed)


def _run(monkeypatch, config: RunModeConfig) -> list[str]:
    import DSA.SQL.dim.borger as borger_module

    monkeypatch.setattr(borger_module, "DfmManager", FakeDfm)
    monkeypatch.setattr(borger_module, "check_soft_delete_threshold", lambda *a, **k: None)

    executed: list[str] = []
    asset_fn = borger_module.dim_Borger
    compute_fn = asset_fn.op.compute_fn
    fn = getattr(compute_fn, "decorated_fn", compute_fn)
    fn(FakeContext(), FakeResource(executed), config)
    return executed


def _find(executed: list[str], fragment: str) -> str:
    matches = [s for s in executed if fragment in s]
    assert matches, f"No executed statement contains {fragment!r}"
    return matches[0]


class TestScopedMerge:

    def test_nmbs_branch_and_bookkeeping_unchanged(self, monkeypatch):
        executed = _run(monkeypatch, RunModeConfig(mode="delta"))
        merge_sql = _find(executed, "WHEN NOT MATCHED BY SOURCE")
        assert "tgt.dw_sk_Borger > 0" in merge_sql
        assert "tgt.dw_is_deleted = 0" in merge_sql
        # OUTPUT bookkeeping (soft-delete threshold source) intact.
        assert "OUTPUT $action" in merge_sql
        assert "src.dw_sk_Borger" in merge_sql
        # Soft-delete/attribute-propagation counts still read from merge_out.
        assert any("src_sk IS NULL" in s for s in executed)
        assert any("src_sk IS NOT NULL" in s for s in executed)


class TestPopulationsansvarAndProtection:
    def test_changed_mapping_reaches_dim_without_changed_patients(self, monkeypatch):
        monkeypatch.setattr(FakeCursor, "changed_patients", 0)
        executed = _run(monkeypatch, RunModeConfig(mode="delta"))
        assert not any("MERGE INTO ScopedTarget" in s for s in executed)
        refresh_sql = _find(executed, "SET b.populationsansvar")
        assert "[ref].[KommuneToPopulationsansvar]" in refresh_sql

    def test_populationsansvar_follows_the_versions_municipality(self, monkeypatch):
        executed = _run(monkeypatch, RunModeConfig(mode="delta"))
        refresh_sql = _find(executed, "SET b.populationsansvar")
        # A citizen without protection gets the populationsansvar of the version's own municipality.
        assert re.search(
            r"else\s+rk\.populationsansvar\s+end", refresh_sql, re.IGNORECASE
        ) and re.search(
            r"as\s+rk\s+on\s+rk\.kommunekode\s*=\s*"
            + re.escape(kommunekode_key_sql("b.kommune_id")),
            refresh_sql,
            re.IGNORECASE,
        )

    def test_populationsansvar_set_after_merge(self, monkeypatch):
        executed = _run(monkeypatch, RunModeConfig(mode="delta"))
        merge_at = executed.index(_find(executed, "MERGE INTO ScopedTarget"))
        refresh_at = executed.index(_find(executed, "SET b.populationsansvar"))
        assert refresh_at > merge_at

    def test_only_retired_versions_of_protected_citizens_are_masked(self, monkeypatch):
        executed = _run(monkeypatch, RunModeConfig(mode="delta"))
        mask_sql = _find(executed, "SET fornavne = NULL")
        assert "tgt.dw_is_deleted = 1" in mask_sql
        assert "WHERE adressebeskyttelse = 1" in mask_sql

    def test_spouse_number_depends_on_the_spouses_own_patient(self, monkeypatch):
        executed = _run(monkeypatch, RunModeConfig(mode="delta"))
        source_sql = _find(executed, "SELECT * INTO ##src_rows_dim_borger_testrun123")
        # The number is selected only behind the lookup of an unprotected, live spouse.
        assert re.search(
            r"CASE WHEN EXISTS \((?:(?!\bEND\b).)*s\.patient_ssn = rp\.related_ssn"
            r"(?:(?!\bEND\b).)*s\.dw_is_deleted = 0(?:(?!\bEND\b).)*s\.address_protection = 0"
            r"(?:(?!\bEND\b).)*THEN rp\.related_ssn\s+END AS aegtefaelle_cpr_nummer",
            source_sql,
            re.DOTALL,
        )
        assert len(re.findall(r"rp\.related_ssn\b", source_sql)) == 2
        # A changed spouse brings the citizen into the delta before the entity keys are read.
        widen_sql = _find(executed, "INSERT INTO ##changed_patients_dim_borger_testrun123")
        assert "rp.related_ssn = s.patient_ssn" in widen_sql
        ek_sql = _find(executed, "SELECT DISTINCT rpb.dw_ek_Borger")
        assert executed.index(widen_sql) < executed.index(ek_sql)


class TestLookbackWindow:
    def test_no_lookback_uses_plain_parameter(self, monkeypatch):
        executed = _run(monkeypatch, RunModeConfig(mode="delta"))
        sql = _find(executed, "SELECT DISTINCT patient_id")
        assert "DATEADD" not in sql
        assert "dw_timestamp_update > ?" in sql

    def test_lookback_applies_dateadd(self, monkeypatch):
        executed = _run(monkeypatch, RunModeConfig(mode="delta", lookback_days=1))
        sql = _find(executed, "SELECT DISTINCT patient_id")
        assert "DATEADD(day, -1, CAST(? AS DATETIME2))" in sql

    @pytest.mark.parametrize(
        ("advance_checkpoint", "expected"),
        [(False, []), (True, [("dim", "Borger", "2026-08-26 04:37:04", "delta")])],
    )
    def test_advance_checkpoint_controls_set(self, monkeypatch, advance_checkpoint, expected):
        _run(monkeypatch, RunModeConfig(mode="delta", advance_checkpoint=advance_checkpoint))
        assert FakeDfm.last.checkpoints_set == expected
