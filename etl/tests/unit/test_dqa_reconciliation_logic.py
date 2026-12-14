# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests pinning the subtle reconciliation decisions made while hardening DQA,
so a future edit can't silently regress them:

- archive_fhir_reconciliation aggregates the delete flag with MIN (not MAX).
- patient_arc_integrity's kept_deleted_dup requires the fhir row to still be active.
- capture builds MIN aggregates, honours the source_key==filter_column guard.
- fhir_server_reconciliation degrades to `1 = 1` when the table has no delete column.

Mock cursors only -- no DB.
"""

import re
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import dqa.checks.sof_view_reconciliation as sof_view_module
import pytest
from dqa.model import Cadence, CheckSpecification, DqaSubject, ReplaySpec, Severity, Track
from dqa.registry import CHECK_TYPES
from DSA.FHIR.utils.sql_on_fhir.period_keys import PERIOD_START_SENTINEL

pytestmark = pytest.mark.unit


def _make_resource(cursor):
    resource = MagicMock()
    conn = MagicMock()
    conn.cursor.return_value = cursor
    resource.get_connection.return_value.__enter__ = MagicMock(return_value=conn)
    resource.get_connection.return_value.__exit__ = MagicMock(return_value=False)
    return resource


def _all_sql(cursor) -> str:
    return "\n".join(str(c.args[0]) for c in cursor.execute.call_args_list)


def _fhir_subject(**kw):
    return DqaSubject(
        name="fhir_encounter",
        track=Track.FHIR,
        table="fhir.Encounter",
        resource_key="mssql_target_staging",
        identity_column="encounter_id",
        replay=ReplaySpec("identifier_value", "ifdb_encounter", "OBJECT_ID"),
        **kw,
    )


# --- archive_fhir_reconciliation: MIN aggregation --------------------------------------


def _recon_spec(**overrides):
    params = {
        "source_table": "arc.ifdb_encounter",
        "source_key": "OBJECT_ID",
        "target_key": "identifier_value",
        "source_deleted": "DELETED",
        "target_deleted": "dw_is_deleted",
    }
    params.update(overrides)
    return CheckSpecification("archive_fhir_reconciliation", Severity.ERROR, Cadence.WEEKLY, params)


def test_archive_fhir_reconciliation_aggregates_delete_flag_with_min():
    cursor = MagicMock()
    cursor.fetchone.return_value = (100, 100, 0, 0, 0)  # src, tgt, missing, extra, mismatch
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    outcome = CHECK_TYPES["archive_fhir_reconciliation"](
        MagicMock(), _fhir_subject(), _recon_spec(), resources
    )
    assert outcome.passed and outcome.violations == 0
    sql = _all_sql(cursor)
    assert "MIN(" in sql and "MAX(" not in sql


def test_archive_fhir_reconciliation_capture_gated_on_flag():
    # capture_replay=True + a gap -> capture is invoked.
    cursor = MagicMock()
    cursor.fetchone.return_value = (100, 100, 5, 0, 0)  # missing=5
    cursor.fetchall.return_value = [("missing_in_target", "k1", None)]
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    with patch("dqa.remediation.capture.capture_archive_fhir_reconciliation_gaps") as cap:
        CHECK_TYPES["archive_fhir_reconciliation"](
            MagicMock(), _fhir_subject(), _recon_spec(capture_replay=True), resources
        )
        assert cap.called

    # capture_replay not set -> never invoked, even with a gap.
    cursor2 = MagicMock()
    cursor2.fetchone.return_value = (100, 100, 5, 0, 0)
    cursor2.fetchall.return_value = [("missing_in_target", "k1", None)]
    resources2 = SimpleNamespace(mssql_target_staging=_make_resource(cursor2))
    with patch("dqa.remediation.capture.capture_archive_fhir_reconciliation_gaps") as cap2:
        CHECK_TYPES["archive_fhir_reconciliation"](
            MagicMock(), _fhir_subject(), _recon_spec(), resources2
        )
        assert not cap2.called


# --- patient_arc_integrity: kept_deleted_dup requires an ACTIVE fhir row ----------


def _patient_subject():
    return DqaSubject(
        name="fhir_patient",
        track=Track.FHIR,
        table="fhir.Patient",
        resource_key="mssql_target_staging",
        identity_column="patient_id",
    )


def _patient_spec():
    return CheckSpecification(
        "patient_arc_integrity",
        Severity.ERROR,
        Cadence.WEEKLY,
        {
            "source_table": "arc.ifdb_patient",
            "source_key": "PATIENT_ID",
            "source_cpr": "CPR",
            "source_deleted": "SLETTET",
            "target_key": "ifdb_patient_id",
            "target_deleted": "dw_is_deleted",
        },
    )


def test_patient_kept_deleted_dup_requires_active_fhir_row():
    cursor = MagicMock()
    cursor.fetchone.side_effect = [(0,), (0, 0, 0)]  # checked, then (orphan, kept, mismatch)
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    outcome = CHECK_TYPES["patient_arc_integrity"](
        MagicMock(), _patient_subject(), _patient_spec(), resources
    )
    assert outcome.passed
    sql = _all_sql(cursor)
    # kept_pred = "<arc deleted> = 1 AND <fhir deleted> <> 1 AND EXISTS(active sibling)"
    # so the soft-deleted-but-mirrored fhir row is excluded.
    assert "<> 1 AND EXISTS (SELECT 1 FROM [arc]" in sql


# --- capture_archive_fhir_reconciliation_gaps: guard + MIN ------------------------------


def test_capture_noop_when_source_key_not_filter_column():
    from dqa.remediation.capture import capture_archive_fhir_reconciliation_gaps

    ctx = MagicMock()
    subject = DqaSubject(
        name="fhir_patient",
        track=Track.FHIR,
        table="fhir.Patient",
        resource_key="mssql_target_staging",
        identity_column="patient_id",
        replay=ReplaySpec("ifdb_patient_id", "ifdb_patient", "PATIENT_ID"),
    )
    resources = SimpleNamespace()  # must not be touched
    capture_archive_fhir_reconciliation_gaps(
        ctx,
        subject,
        resources,
        source_table="arc.ifdb_patient",
        source_key="CPR",  # != filter_column PATIENT_ID -> no-op + warning
        target_key="patient_ssn",
        source_deleted=None,
        target_deleted=None,
    )
    assert ctx.log.warning.called


def test_capture_builds_min_aggregates():
    from dqa.remediation.capture import capture_archive_fhir_reconciliation_gaps

    cursor = MagicMock()
    cursor.fetchone.return_value = (5,)  # distinct-key count, under the guard
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    capture_archive_fhir_reconciliation_gaps(
        MagicMock(),
        _fhir_subject(),
        resources,
        source_table="arc.ifdb_encounter",
        source_key="OBJECT_ID",
        target_key="identifier_value",
        source_deleted="DELETED",
        target_deleted="dw_is_deleted",
    )
    assert "MIN(" in _all_sql(cursor)


# --- fhir_server_reconciliation: no delete column -> "1 = 1" ----------------------


def _fsr(deleted_column, resource_table, fetchone_seq):
    cursor = MagicMock()
    cursor.fetchone.side_effect = fetchone_seq
    resources = SimpleNamespace(
        mssql_target_staging=_make_resource(cursor), fhir_database=MagicMock()
    )
    subject = DqaSubject(
        name=f"fhir_{resource_table}",
        track=Track.FHIR,
        table=f"fhir.{resource_table.capitalize()}",
        resource_key="mssql_target_staging",
        identity_column=f"{resource_table}_id",
    )
    spec = CheckSpecification(
        "fhir_server_reconciliation",
        Severity.WARN,
        Cadence.WEEKLY,
        {"resource_table": resource_table, "deleted_column": deleted_column},
        requires=("fhir_database",),
    )
    with patch(
        "dqa.checks.fhir_server_reconciliation.stage_fhir_server_ids",
        return_value=("##stg", 3),
    ):
        outcome = CHECK_TYPES["fhir_server_reconciliation"](MagicMock(), subject, spec, resources)
    return outcome, cursor


def test_fhir_server_reconciliation_no_delete_column_uses_all_rows():
    outcome, cursor = _fsr(None, "organization", [(5,), (0,), (0,)])
    assert outcome.passed
    sql = _all_sql(cursor)
    assert "WHERE 1 = 1" in sql


def test_fhir_server_reconciliation_scopes_to_active_rows_with_delete_column():
    outcome, cursor = _fsr("dw_is_deleted", "encounter", [(5,), (0,), (0,)])
    sql = _all_sql(cursor)
    assert "IS NULL OR" in sql and "<> 1" in sql


# --- sof_view_reconciliation: the view keys it compares --------------------------------


class _FakeSofPg:
    """Aidbox: the view's columns, then its rows; records every query."""

    def __init__(self, columns: list[str], rows: list[tuple]):
        self.columns = columns
        self.rows = rows
        self.queries: list[tuple[str, object]] = []

    def get_connection(self):
        fake = self

        class _Cursor:
            def __init__(self):
                self.pending: list[tuple] = []

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def execute(self, sql, params=None):
                fake.queries.append((sql, params))
                if "information_schema.columns" in sql:
                    self.pending = [(c,) for c in fake.columns]
                elif "FROM sof." in sql:
                    self.pending = list(fake.rows)

            def fetchone(self):
                return ("0.1",)

            def fetchall(self):
                rows, self.pending = self.pending, []
                return rows

            def fetchmany(self, n):
                rows, self.pending = self.pending[:n], self.pending[n:]
                return rows

        conn = SimpleNamespace(cursor=lambda name=None: _Cursor())
        cm = MagicMock()
        cm.__enter__ = MagicMock(return_value=conn)
        cm.__exit__ = MagicMock(return_value=False)
        return cm


def test_sof_view_reconciliation_stages_keys_as_the_load_does_before_the_checkpoint():
    """Keys reach staging as the SoF MERGE keys them, for resources before the checkpoint only.

    An absent period start must become the sentinel the flat table holds, or every
    forEachOrNull row is reported missing; and a resource at the checkpoint itself has
    not been loaded yet, so its rows must not be compared. Flat rows count only while
    live: the cleanup retires a row by setting dw_is_deleted, and must turn the check green.
    """
    checkpoint = "2026-11-18T10:00:00+00:00"
    pg = _FakeSofPg(
        ["patient_id", "address_period_start", "address_period_end"],
        [("p1", None), ("p2", None)],
    )
    staged: list[tuple] = []

    def _bulk_load(_conn, _cur, stage, _columns, batches):
        rows = [row for batch in batches for row in batch]
        if "sof_keys" in stage:
            staged.extend(rows)
        return len(rows)

    cursor = MagicMock()
    cursor.fetchone.return_value = (0, 0)
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor), fhir_database=pg)
    subject = DqaSubject(
        name="fhir_patient_address",
        track=Track.FHIR,
        table="fhir.Patient_Address",
        resource_key="mssql_target_staging",
        identity_column="patient_id",
    )
    spec = CheckSpecification(
        "sof_view_reconciliation",
        Severity.ERROR,
        Cadence.WEEKLY,
        {"view": "patient_address_view"},
        requires=("fhir_database",),
    )
    checkpoints = MagicMock()
    checkpoints.return_value.get_checkpoint.return_value = checkpoint
    with (
        patch.object(sof_view_module, "DfmManager", checkpoints),
        patch.object(sof_view_module, "build_sof_stage_ddl", return_value="CREATE"),
        patch.object(sof_view_module, "bulk_load", side_effect=_bulk_load),
        patch.object(sof_view_module, "stage_fhir_server_ids", return_value=("##recent", 0)),
    ):
        CHECK_TYPES["sof_view_reconciliation"](MagicMock(), subject, spec, resources)

    assert staged == [("p1", PERIOD_START_SENTINEL), ("p2", PERIOD_START_SENTINEL)]
    ((view_sql, view_params),) = [(q, p) for q, p in pg.queries if "FROM sof." in q]
    assert re.search(r"r\.ts\s*<\s*%s", view_sql, re.I), view_sql
    assert not re.search(r"r\.ts\s*(<=|>=|>)", view_sql, re.I), view_sql
    assert view_params == [checkpoint]
    flat_reads = [
        str(c.args[0])
        for c in cursor.execute.call_args_list
        if "[fhir].[Patient_Address]" in str(c.args[0])
    ]
    assert flat_reads, "the check never read the flat table: the scan is broken"
    for sql in flat_reads:
        assert re.search(r"f\.\[dw_is_deleted\]\s*<>\s*1", sql, re.I), sql


class TestBoundColumnResolvesInTheSource:
    """The reconciliation's bound column must exist where it is queried.

    ``source_archive_reconciliation`` builds «SELECT ... FROM <source_table>» and puts the
    extract's ``upper_bound_column`` in a CASE over that FROM, with its alias
    stripped. If the extract qualifies the column because it lives on a JOINED
    table, the column is not in the source and Oracle answers ORA-00904 — and the
    whole weekly archive reconciliation fails. The fix is a derived table that
    projects the bound column next to the merge keys.
    """

    def test_a_qualified_bound_needs_a_derived_source(self) -> None:
        from dqa.config.arc_subjects import _ARC

        offenders: list[str] = []
        for spec in _ARC:
            name, _table, source, _archive_cfg, extract_cfg = spec[:5]
            bound = getattr(extract_cfg, "upper_bound_column", None)
            if not bound or "." not in bound:
                continue  # unqualified: the column sits on the source table itself
            derived = source.lstrip().startswith("(SELECT")
            projected = bound.split(".")[-1] in source
            if not (derived and projected):
                offenders.append(f"{name}: extract bounds on {bound!r}, source is {source!r}")
        assert not offenders, "bound column cannot resolve in the source: " + "; ".join(offenders)

    def test_a_derived_source_carries_the_merge_keys_and_the_bound(self) -> None:
        """Otherwise staging the source keys fails."""
        from dqa.config import ALL_SUBJECTS
        from dqa.model import Track

        derived = [
            (s.name, spec.params)
            for s in ALL_SUBJECTS
            if s.track is Track.ARCHIVE
            for spec in s.checks
            if spec.params["source_table"].lstrip().startswith("(SELECT")
        ]
        assert derived, "no derived arc source found -- the scan is broken"
        offenders: list[str] = []
        for name, params in derived:
            projected = [*params["key_columns"], params.get("flow_start_bound_column") or ""]
            for column in projected:
                if column not in params["source_table"]:
                    offenders.append(f"{name}: {column} is not projected")
        assert not offenders, "derived source lacks columns: " + "; ".join(offenders)


class TestArcSubjectBound:
    """Which window bounds the missing direction, taken from the DFM configs."""

    @staticmethod
    def _subject(extract_kwargs: dict):
        from core.dfm_config import ArchiveMergeConfig
        from dqa.config.arc_common import ArchiveSource, build_arc_subject
        from DSI.connectors.extract_config import DfmExtractConfig

        # A flow_start_key distinct from every checkpoint_from: the bound must not read it.
        archive_cfg = ArchiveMergeConfig(
            source_schema="ext",
            source_table="src_t",
            target_schema="arc",
            target_table="src_t",
            merge_keys=("id",),
            non_key_columns=("x",),
            flow_start_key=("dfm", "archive_flow_start"),
        )
        extract_cfg = DfmExtractConfig(
            source_schema="dbo", source_table="t", target_table="src_t", **extract_kwargs
        )
        source = ArchiveSource("src", "mssql", "src_mssql", ("src_job",))
        (spec,) = build_arc_subject(
            source, "arc_src_t", "arc.src_t", None, archive_cfg, extract_cfg
        ).checks
        return spec.params

    @pytest.mark.parametrize(
        ("extract_kwargs", "expected"),
        [
            pytest.param(
                {
                    "delta_column": "Changed",
                    "lookback_days": 3,
                    "checkpoint_from": ("arc", "src_t"),
                    "upper_bound_column": "Modified",
                    "flow_start_from": ("dfm", "extract_ceiling"),
                },
                ("Modified", ["dfm", "extract_ceiling"], None),
                id="the extract ceiling wins and needs no lookback",
            ),
            pytest.param(
                {
                    "delta_expression": "TRY_CAST([D] AS DATETIME2)",
                    "lookback_days": 7,
                    "checkpoint_from": ("arc", "src_t"),
                },
                ("dqa_delta_value", ["arc", "src_t"], 7),
                id="without a ceiling the delta is bounded at its checkpoint less lookback",
            ),
            pytest.param(
                {
                    "delta_column": "RECID",
                    "checkpoint_type": "int",
                    "lookback_days": 7,
                    "checkpoint_from": ("arc", "src_t"),
                },
                (None, None, None),
                id="an int delta cannot compare to a checkpoint timestamp",
            ),
            pytest.param(
                {
                    "is_full_load": True,
                    "delta_column": "Changed",
                    "checkpoint_from": ("arc", "src_t"),
                },
                (None, None, None),
                id="a full load is unbounded",
            ),
            pytest.param(
                {"delta_column": "Changed", "lookback_days": 7},
                (None, None, None),
                id="no checkpoint row to bound against",
            ),
        ],
    )
    def test_bound(self, extract_kwargs: dict, expected: tuple) -> None:
        params = self._subject(extract_kwargs)
        assert (
            params.get("flow_start_bound_column"),
            params.get("flow_start_state"),
            params.get("flow_start_lookback_days"),
        ) == expected


class TestMissingOnly:
    """A bounded source against an unbounded archive makes the extra direction noise."""

    @staticmethod
    def _run(params: dict, fetchone: list) -> list[str]:
        from types import SimpleNamespace
        from unittest.mock import MagicMock

        from dqa.checks.source_archive_reconciliation import source_archive_reconciliation

        executed: list[str] = []
        cur = MagicMock()
        cur.execute.side_effect = lambda sql, *a, **k: executed.append(sql)
        cur.fetchone.side_effect = fetchone
        conn = MagicMock()
        conn.cursor.return_value = cur
        scur = MagicMock()
        # One source key plus its within_bound flag, as the staging query returns them.
        scur.fetchmany.side_effect = [[("1", 1)], []]
        sconn = MagicMock()
        sconn.cursor.return_value = scur
        resources = SimpleNamespace(mssql_target_staging=MagicMock(), ifdb_oracle=MagicMock())
        resources.mssql_target_staging.get_connection.return_value.__enter__.return_value = conn
        resources.ifdb_oracle.get_connection.return_value.__enter__.return_value = sconn
        subject = SimpleNamespace(
            name="arc_x", table="arc.ifdb_x", resource_key="mssql_target_staging", replay=None
        )
        spec = SimpleNamespace(
            params={"source_table": "IFDB.X", "key_columns": ["OBJEKT_ID"], **params}
        )
        source_archive_reconciliation(MagicMock(), subject, spec, resources)
        return executed

    def test_skips_the_full_archive_anti_join(self) -> None:
        # Two counts only: source keys, then missing keys.
        executed = self._run({"missing_only": True}, [(1, 1), (0,)])
        assert not any("LEFT JOIN" in sql for sql in executed)

    def test_without_it_the_extra_direction_still_runs(self) -> None:
        executed = self._run({}, [(1, 1), (0,), (5, 0, 0)])
        assert any("LEFT JOIN" in sql for sql in executed)


class TestPlanRemediation:
    """Each queued arc key is acted on from its state now, not from when the check ran."""

    @pytest.mark.parametrize(
        ("kind", "in_source", "arc_flag", "expected"),
        [
            ("missing", True, None, "replay"),
            ("missing", True, True, "replay"),
            ("missing", True, False, "resolved"),
            ("missing", False, None, "resolved"),
            ("vanished", False, False, "soft_delete"),
            ("vanished", False, True, "resolved"),
            ("vanished", True, False, "resolved"),
            ("marked_deleted", True, True, "replay"),
            ("marked_deleted", True, False, "resolved"),
            ("marked_deleted", False, True, "resolved"),
        ],
    )
    def test_plan(self, kind: str, in_source: bool, arc_flag, expected: str) -> None:
        from dqa.remediation.arc_remediation import plan_remediation
        from dqa.remediation.capture import (
            REF_ARC_MISSING,
            REF_ARC_PRESENT_BUT_MARKED_DELETED,
            REF_ARC_VANISHED,
        )

        ref = {
            "missing": REF_ARC_MISSING,
            "vanished": REF_ARC_VANISHED,
            "marked_deleted": REF_ARC_PRESENT_BUT_MARKED_DELETED,
        }[kind]
        # A second key in the opposite state guards against deciding per batch, not per key.
        plan = plan_remediation(
            {ref: ["101", "202"]},
            {"101"} if in_source else {"202"},
            {"101": arc_flag} if arc_flag is not None else {"202": not bool(arc_flag)},
        )
        buckets = {
            "replay": plan.replay,
            "soft_delete": plan.soft_delete,
            "resolved": plan.resolved,
        }
        assert [name for name, items in buckets.items() if (ref, "101") in items] == [expected]
