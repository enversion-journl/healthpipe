# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Regression tests for the pre-PR review fixes:

- s1: dqa_fhir_server_cleanup refuses to soft-delete when the server returns 0 live
  ids (would otherwise retire the whole table), and fhir_server_reconciliation
  skips the stale diff (no false 100%-stale) in the same situation.
- s2: dso_reconciliation reports counts only and skips the (second, linked-server)
  example-key diff on large tables.
- s3: replay._build_run_config binds config to the resolved job's ACTUAL op nodes
  and drops fields an op doesn't declare (mirrors period_orchestrator), so a
  renamed op or an unaccepted field can't silently corrupt the replay config.

Mock cursors / fakes only -- no DB.
"""

import re
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest
from dqa.model import Cadence, CheckSpecification, DqaSubject, Severity, Track
from dqa.registry import CHECK_TYPES

pytestmark = pytest.mark.unit


def _conn_cm(cursor):
    conn = MagicMock()
    conn.cursor.return_value = cursor
    cm = MagicMock()
    cm.__enter__ = MagicMock(return_value=conn)
    cm.__exit__ = MagicMock(return_value=False)
    return cm


def _make_resource(cursor):
    resource = MagicMock()
    resource.get_connection.return_value = _conn_cm(cursor)
    return resource


def _all_sql(cursor) -> str:
    return "\n".join(str(c.args[0]) for c in cursor.execute.call_args_list if c.args)


# --- s1: fhir_server_cleanup refuses when the server returned 0 live ids ----------


def test_fhir_server_cleanup_refuses_on_zero_live_ids():
    from dqa.remediation.fhir_server_cleanup import (
        FhirServerCleanupConfig,
        dqa_fhir_server_cleanup,
    )

    cursor = MagicMock()
    staging = _make_resource(cursor)
    ctx = dg.build_asset_context(
        resources={"mssql_target_staging": staging, "fhir_database": MagicMock()}
    )
    with patch(
        "dqa.remediation.fhir_server_cleanup.stage_fhir_server_ids",
        return_value=("##stg", 0),  # server returned ZERO live ids
    ):
        # The guard aborts (dg.Failure) before any target is counted or mutated.
        with pytest.raises(dg.Failure):
            dqa_fhir_server_cleanup(ctx, FhirServerCleanupConfig(entity="encounter"))
    # Crucially, NO soft-delete UPDATE (indeed no query at all) was ever issued.
    assert "UPDATE" not in _all_sql(cursor).upper()


def test_fhir_server_cleanup_scopes_to_rows_predating_snapshot():
    from dqa.remediation.fhir_server_cleanup import (
        FhirServerCleanupConfig,
        dqa_fhir_server_cleanup,
    )

    cursor = MagicMock()
    # 1) cutoff (SELECT SYSUTCDATETIME()), then 2) the Pass-1 stale COUNT for fhir.Patient.
    cursor.fetchone.side_effect = [("2026-07-02 12:00:00",), (0,), (0,)]
    staging = _make_resource(cursor)
    ctx = dg.build_asset_context(
        resources={"mssql_target_staging": staging, "fhir_database": MagicMock()}
    )
    with patch(
        "dqa.remediation.fhir_server_cleanup.stage_fhir_server_ids",
        return_value=("##stg", 5),  # live ids present -> proceeds past the live==0 guard
    ):
        dqa_fhir_server_cleanup(ctx, FhirServerCleanupConfig(entity="patient"))

    calls = [str(c.args[0]) for c in cursor.execute.call_args_list if c.args]
    # The cutoff is captured BEFORE the server snapshot (staging).
    assert calls[0] == "SELECT SYSUTCDATETIME()"
    sql = "\n".join(calls)
    # Stale predicate now excludes rows inserted after the snapshot (race with a
    # concurrent SoF projection), while still including legacy NULL-timestamp rows.
    assert "NOT EXISTS" in sql
    assert "f.[dw_timestamp_insert] <= '2026-07-02 12:00:00'" in sql
    assert "f.[dw_timestamp_insert] IS NULL" in sql
    assert "UPDATE" not in sql.upper()  # 0 stale -> nothing soft-deleted


# --- s1: fhir_server_reconciliation skips the stale diff on 0 live ids ------------


def _fsr_subject():
    return DqaSubject(
        name="fhir_encounter",
        track=Track.FHIR,
        table="fhir.Encounter",
        resource_key="mssql_target_staging",
        identity_column="encounter_id",
    )


def test_fhir_server_reconciliation_fails_without_diff_on_zero_live_ids():
    cursor = MagicMock()
    cursor.fetchone.side_effect = [(5,)]  # only active_in_flat is queried
    resources = SimpleNamespace(
        mssql_target_staging=_make_resource(cursor), fhir_database=MagicMock()
    )
    spec = CheckSpecification(
        "fhir_server_reconciliation",
        Severity.WARN,
        Cadence.WEEKLY,
        {"resource_table": "encounter", "deleted_column": "dw_is_deleted"},
        requires=("fhir_database",),
    )
    with patch(
        "dqa.checks.fhir_server_reconciliation.stage_fhir_server_ids",
        return_value=("##stg", 0),  # server returned ZERO live ids
    ):
        outcome = CHECK_TYPES["fhir_server_reconciliation"](
            MagicMock(), _fsr_subject(), spec, resources
        )
    # The anomaly FAILS the check (visible in dqa.Results/dqa_summary), but with
    # violations=0 -- no row was actually judged stale.
    assert not outcome.passed and outcome.violations == 0
    assert outcome.extra["live_in_server"] == 0
    assert outcome.extra["stale_in_flat"] == -1
    assert "note" in outcome.extra
    # The expensive stale anti-join was NOT run (no false 100%-stale).
    assert "NOT EXISTS" not in _all_sql(cursor)


# --- s2: dso_reconciliation gates the example-key diff by table size --------------


def _run_dso(*, checked, missing, extra, mismatch, fetchall_first, examples_max=None):
    from dqa.checks.dso_reconciliation import dso_reconciliation

    cursor = MagicMock()
    cursor.fetchall.side_effect = fetchall_first
    # checked, then the single-pass (missing, extra, mismatch) row.
    cursor.fetchone.side_effect = [(checked,), (missing, extra, mismatch)]
    resources = SimpleNamespace(mssql_source_dso=_make_resource(cursor))
    params = {"pk": ["encounter_id"], "staging_db": "staging", "linked_server": "STAGING_LINK"}
    if examples_max is not None:
        params["examples_max_checked"] = examples_max
    subject = DqaSubject(
        name="dso_x",
        track=Track.FHIR,
        table="fhir.Encounter",
        resource_key="mssql_source_dso",
        results_resource_key="mssql_target_staging",
        identity_column="encounter_id",
    )
    spec = CheckSpecification("dso_reconciliation", Severity.ERROR, Cadence.DSO, params)
    outcome = dso_reconciliation(MagicMock(), subject, spec, resources)
    return outcome, cursor


def test_dso_reconciliation_skips_examples_on_large_table():
    # checked (6M) > default threshold (5M), with violations -> examples skipped.
    outcome, cursor = _run_dso(
        checked=6_000_000, missing=2, extra=0, mismatch=0, fetchall_first=[[]]
    )
    assert not outcome.passed and outcome.violations == 2
    assert outcome.examples == []
    assert outcome.extra.get("examples_skipped_large_table") is True
    # The second (linked-server) example diff was NOT run.
    assert "TOP 30" not in _all_sql(cursor)


def test_dso_reconciliation_runs_examples_on_small_table():
    # small table with a violation -> examples query DOES run (behaviour preserved).
    outcome, cursor = _run_dso(
        checked=10,
        missing=2,
        extra=0,
        mismatch=0,
        fetchall_first=[[], [("missing_in_dso", "k1", None)]],
    )
    assert not outcome.passed and outcome.violations == 2
    assert outcome.examples == [{"kind": "missing_in_dso", "key": "k1"}]
    assert "examples_skipped_large_table" not in outcome.extra
    assert "TOP 30" in _all_sql(cursor)


# --- s3: replay._build_run_config binds to actual op nodes + filters fields -------


def _node(name, fields):
    return SimpleNamespace(
        name=name,
        config_schema=SimpleNamespace(config_type=SimpleNamespace(fields=fields)),
    )


_RUNMODE_FIELDS = {
    "mode": 1,
    "advance_checkpoint": 1,
    "id_filter_table": 1,
    "id_filter_column": 1,
}


def test_build_run_config_binds_ids_config_to_server_op():
    from dqa.remediation.replay import _build_run_config

    job = SimpleNamespace(
        all_node_defs=[
            _node("fhir_server_encounter_dfm", dict(_RUNMODE_FIELDS)),
            _node("sof_encounter_dfm", dict(_RUNMODE_FIELDS)),
            _node("dso_sync_fhir_encounter_dfm", dict(_RUNMODE_FIELDS)),
            _node("some_infra_op", {}),  # no config fields -> skipped
        ]
    )
    desired = {
        "fhir_server_encounter_dfm": {
            "mode": "ids",
            "id_filter_column": "OBJECT_ID",
            "id_filter_table": "dqa.v_replay_ifdb_encounter",
            "advance_checkpoint": False,
        },
        "sof_encounter_dfm": {"advance_checkpoint": False},
        "dso_sync_fhir_encounter_dfm": {"advance_checkpoint": False},
    }
    rc = _build_run_config(job, desired)
    srv = rc["ops"]["fhir_server_encounter_dfm"]["config"]
    assert srv["mode"] == "ids" and srv["id_filter_table"] == "dqa.v_replay_ifdb_encounter"
    assert rc["ops"]["sof_encounter_dfm"]["config"] == {"advance_checkpoint": False}
    assert rc["ops"]["dso_sync_fhir_encounter_dfm"]["config"] == {"advance_checkpoint": False}
    assert "some_infra_op" not in rc["ops"]


def test_build_run_config_drops_fields_the_op_does_not_declare():
    from dqa.remediation.replay import _build_run_config

    # op declares only advance_checkpoint -> the ids fields are dropped, not sent.
    job = SimpleNamespace(all_node_defs=[_node("x", {"advance_checkpoint": 1})])
    rc = _build_run_config(job, {"x": {"mode": "ids", "advance_checkpoint": False}})
    assert rc["ops"]["x"]["config"] == {"advance_checkpoint": False}


def test_build_run_config_leaves_unknown_op_unbound():
    from dqa.remediation.replay import _build_run_config

    # If a rename made the desired key miss every node, nothing is bound (then
    # _check_replay_binding aborts on the missing node / unbound server op).
    job = SimpleNamespace(
        all_node_defs=[_node("fhir_server_encounter_dfm_feature_x", dict(_RUNMODE_FIELDS))]
    )
    rc = _build_run_config(job, {"fhir_server_encounter_dfm": {"mode": "ids"}})
    assert rc["ops"] == {}


# --- _check_replay_binding: only the DANGEROUS binding gaps abort ------------------

_REPLAY_ASSETS = [
    "fhir_server_encounter_dfm",
    "sof_encounter_dfm",
    "dso_sync_fhir_encounter_dfm",
]
_SERVER_OK = {
    "fhir_server_encounter_dfm": {
        "config": {"mode": "ids", "id_filter_table": "dqa.v_replay_ifdb_encounter"}
    }
}


def test_binding_allows_configless_op_to_run_with_defaults():
    from dqa.remediation.replay import _check_replay_binding

    # Regression: dso_sync_fhir_*_dfm takes NO run config, so it binds nothing --
    # that must not abort the replay (it runs with defaults; its delta sync is
    # watermark-driven). Previously any unbound op raised
    # "could not bind run config for ops [...]".
    run_config = {
        "ops": {
            **_SERVER_OK,
            "sof_encounter_dfm": {"config": {"advance_checkpoint": False}},
            # dso_sync_fhir_encounter_dfm: not bound (no config schema)
        }
    }
    defaulted = _check_replay_binding(
        _REPLAY_ASSETS, "fhir_server_encounter_dfm", set(_REPLAY_ASSETS), run_config
    )
    assert defaulted == ["dso_sync_fhir_encounter_dfm"]


def test_binding_aborts_when_an_intended_op_node_is_missing():
    from dqa.remediation.replay import _check_replay_binding

    # The op node itself is absent from the resolved job (rename / drift) -> abort.
    node_names = {"fhir_server_encounter_dfm", "sof_encounter_dfm"}  # dso missing
    with pytest.raises(dg.Failure, match="no op node found"):
        _check_replay_binding(
            _REPLAY_ASSETS, "fhir_server_encounter_dfm", node_names, {"ops": _SERVER_OK}
        )


def test_binding_aborts_when_server_op_lacks_ids_config():
    from dqa.remediation.replay import _check_replay_binding

    # Server op bound without ids mode (or not bound at all) -> abort: replaying
    # would re-post EVERY resource in delta/full mode.
    with pytest.raises(dg.Failure, match="ids-mode config"):
        _check_replay_binding(
            _REPLAY_ASSETS, "fhir_server_encounter_dfm", set(_REPLAY_ASSETS), {"ops": {}}
        )
    with pytest.raises(dg.Failure, match="ids-mode config"):
        _check_replay_binding(
            _REPLAY_ASSETS,
            "fhir_server_encounter_dfm",
            set(_REPLAY_ASSETS),
            {"ops": {"fhir_server_encounter_dfm": {"config": {"mode": "delta"}}}},
        )


# --- N2: replay recheck scopes to active rows (ignores soft-deleted stragglers) ---


def _replay_subject(*, deleted_column, required=False):
    from dqa.model import ReplaySpec

    params = {
        "column": "service_provider_id",
        "parent_table": "fhir.Organization",
        "parent_key": "organization_id",
    }
    if required:
        params["required"] = True
    return DqaSubject(
        name="fhir_encounter",
        track=Track.FHIR,
        table="fhir.Encounter",
        resource_key="mssql_target_staging",
        identity_column="encounter_id",
        replay=ReplaySpec("identifier_value", "ifdb_encounter", "OBJECT_ID"),
        deleted_column=deleted_column,
        checks=(
            CheckSpecification(
                "referential_integrity",
                Severity.ERROR,
                Cadence.WEEKLY,
                params,
                name_suffix="service_provider_id",
            ),
        ),
    )


def _run_recheck(subject):
    from dqa.remediation.replay import _recheck_and_resolve

    cursor = MagicMock()
    cursor.fetchall.return_value = [("service_provider_id",)]  # one pending referential ref
    cursor.rowcount = 0  # int, so the `rowcount > 0` guard doesn't hit a MagicMock
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    _recheck_and_resolve(MagicMock(), resources, subject, "ifdb_encounter")
    return _all_sql(cursor)


def test_recheck_scopes_dangling_to_active_rows_with_deleted_column():
    sql = _run_recheck(_replay_subject(deleted_column="dw_is_deleted"))
    # The "still dangling?" EXISTS ignores soft-deleted stragglers, matching the
    # active-scoped referential_integrity check -> the key can converge to resolved.
    assert "(src.[dw_is_deleted] IS NULL OR src.[dw_is_deleted] <> 1)" in sql


def test_recheck_no_active_filter_without_deleted_column():
    sql = _run_recheck(_replay_subject(deleted_column=None))
    # No soft-delete column on the subject -> no active-row filter in the recheck.
    assert "dw_is_deleted" not in sql


def test_recheck_uses_full_predicate_for_required_edges():
    # For a required FK, the check flags NULL/sentinel values too -- the recheck
    # must rebuild the SAME predicate (violation_predicate), or a still-NULL FK
    # would pass the dangling-only test and be wrongly flipped to 'resolved'
    # (then re-captured next week: endless churn).
    sql = _run_recheck(_replay_subject(deleted_column=None, required=True))
    assert "src.[service_provider_id] IS NULL" in sql
    assert "NOT EXISTS" in sql  # the dangling branch is still there too


def test_recheck_flips_unresolvable_after_max_attempts():
    # Keys still failing after N attempts leave the replay loop: a third UPDATE
    # flips the still-pending rows with attempts >= unresolvable_after (default 3)
    # to status='unresolvable' (feeder views select 'pending' only).
    sql = _run_recheck(_replay_subject(deleted_column=None))
    assert "status = 'unresolvable'" in sql
    assert "q.attempts >= 3" in sql


def test_capture_clears_overflow_marker_on_successful_merge():
    from dqa.remediation.capture import capture_referential_violations

    cursor = MagicMock()
    cursor.fetchone.return_value = (5,)  # under the guard -> MERGE path
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    subject = _replay_subject(deleted_column=None)
    capture_referential_violations(
        MagicMock(),
        subject,
        subject.checks[0],
        resources,
        where="src.[service_provider_id] IS NOT NULL",
        reference_column="service_provider_id",
        target="fhir.Organization.organization_id",
    )
    sql = _all_sql(cursor)
    assert "MERGE [dqa].[RemediationQueue]" in sql
    # A stale overflow marker from a previous oversized capture is cleared on the
    # successful (under-guard) path too, not only on the next overflow.
    assert "DELETE FROM [dqa].[RemediationQueue]" in sql
    assert "[business_key] IS NULL" in sql


def test_check_and_recheck_share_the_violation_predicate():
    from dqa.checks.referential_integrity import violation_predicate

    params = {
        "column": "service_provider_id",
        "parent_table": "fhir.Organization",
        "parent_key": "organization_id",
        "required": True,
        "ignore_values": [""],
    }
    pred = violation_predicate(params, "src")
    # Both branches, qualified to the alias.
    assert "src.[service_provider_id] IS NULL" in pred
    assert "OR src.[service_provider_id] = ''" in pred
    assert "NOT EXISTS (SELECT 1 FROM [fhir].[Organization] tgt" in pred
    # Optional edge -> dangling branch only.
    optional = violation_predicate({**params, "required": False}, "src")
    assert "IS NULL" not in optional.split("NOT EXISTS")[0]


# --- N1: dqa.results persistence uses N-prefixed (Unicode-safe) literals ----------


def test_persist_uses_nprefixed_literals():
    from dqa.model import CheckOutcome
    from dqa.result import _persist

    cursor = MagicMock()
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    subject = DqaSubject(
        name="fhir_encounter",
        track=Track.FHIR,
        table="fhir.Encounter",
        resource_key="mssql_target_staging",
        identity_column="encounter_id",
    )
    spec = CheckSpecification(
        "uniqueness",
        Severity.ERROR,
        Cadence.DAILY,
        {"grain": "identifier_value"},
        name_suffix="business_key",
    )
    outcome = CheckOutcome(
        passed=False, checked=10, violations=2, examples=["Ærø", "café"], extra={"note": "dåb"}
    )
    _persist(SimpleNamespace(run_id="run-1"), subject, spec, outcome, False, resources)
    sql = _all_sql(cursor)
    assert "N'fhir'" in sql  # a plain text column is N-prefixed
    assert "N'[" in sql  # examples_json literal is N-prefixed
    assert "N'{" in sql  # detail_json literal is N-prefixed


# --- N3: not_null counts offending ROWS, not summed NULL cells --------------------


def _plain_subject():
    return DqaSubject(
        name="fhir_x",
        track=Track.FHIR,
        table="fhir.X",
        resource_key="mssql_target_staging",
        identity_column="x_id",
    )


def test_not_null_counts_rows_not_cells():
    cursor = MagicMock()
    # (COUNT(*), rows-with->=1-null, null_a, null_b): 10 rows, 3 bad rows, 3+2 = 5 cells.
    cursor.fetchone.return_value = (10, 3, 3, 2)
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    spec = CheckSpecification("not_null", Severity.ERROR, Cadence.DAILY, {"columns": ["a", "b"]})
    outcome = CHECK_TYPES["not_null"](MagicMock(), _plain_subject(), spec, resources)

    assert outcome.checked == 10
    assert outcome.violations == 3  # ROWS, not the 5 summed cells
    assert outcome.extra["null_cells"] == 5  # old cell metric preserved in extra
    assert outcome.extra["null_counts"] == {"a": 3, "b": 2}
    # SQL asks for rows with any required NULL.
    assert "[a] IS NULL OR [b] IS NULL" in _all_sql(cursor)


# --- sentinel_rate: DWH -1 unknown-member rate (replaces the DWH not_null) --------


def _dwh_subject():
    return DqaSubject(
        name="dwh_x",
        track=Track.DWH,
        table="fct.X",
        resource_key="mssql_target_staging",
        identity_column="DW_EK_X",
    )


def test_sentinel_rate_observability_reports_rates_and_passes():
    cursor = MagicMock()
    # (COUNT(*), sentinels_a, sentinels_b): 200 rows; a: 50 (-1), b: 0.
    cursor.fetchone.return_value = (200, 50, 0)
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    spec = CheckSpecification(
        "sentinel_rate", Severity.INFO, Cadence.DAILY, {"columns": ["a", "b"]}
    )
    outcome = CHECK_TYPES["sentinel_rate"](MagicMock(), _dwh_subject(), spec, resources)

    assert outcome.passed and outcome.violations == 0  # no max_rate -> observability
    assert outcome.checked == 200
    assert outcome.extra["rates"] == {"a": 0.25, "b": 0.0}
    assert outcome.examples[0] == {"column": "a", "rate": 0.25, "sentinel_rows": 50}
    assert "[a] = -1" in _all_sql(cursor)  # default sentinel -1


def test_sentinel_rate_fails_when_max_rate_exceeded():
    cursor = MagicMock()
    cursor.fetchone.return_value = (200, 50, 10)  # a: 25%, b: 5%
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    spec = CheckSpecification(
        "sentinel_rate", Severity.WARN, Cadence.DAILY, {"columns": ["a", "b"], "max_rate": 0.10}
    )
    outcome = CHECK_TYPES["sentinel_rate"](MagicMock(), _dwh_subject(), spec, resources)

    assert not outcome.passed
    assert outcome.violations == 1  # only 'a' exceeds 10%
    assert outcome.extra["columns_exceeding"] == ["a"]


def test_sentinel_rate_per_column_dict_caps():
    cursor = MagicMock()
    cursor.fetchone.return_value = (200, 50, 10, 40)  # a: 25%, b: 5%, c: 20%
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    spec = CheckSpecification(
        "sentinel_rate",
        Severity.WARN,
        Cadence.DAILY,
        # a capped at 30% (under -> ok), b capped at 2% (over -> flags),
        # c has NO cap (observability-only despite its 20%).
        {"columns": ["a", "b", "c"], "max_rate": {"a": 0.30, "b": 0.02}},
    )
    outcome = CHECK_TYPES["sentinel_rate"](MagicMock(), _dwh_subject(), spec, resources)

    assert not outcome.passed
    assert outcome.violations == 1
    assert outcome.extra["columns_exceeding"] == ["b"]
    assert outcome.extra["rates"] == {"a": 0.25, "b": 0.05, "c": 0.2}


def test_dwh_subjects_use_sentinel_rate_not_not_null():
    from dqa.config.dwh_subjects import _SENTINEL_MAX_RATES, DWH_SUBJECTS

    for s in DWH_SUBJECTS:
        types = {c.check_type for c in s.checks}
        assert "not_null" not in types, f"{s.name} still carries a redundant not_null"
        sr = [c for c in s.checks if c.check_type == "sentinel_rate"]
        if sr:  # facts with DW_EK_ FK columns in lineage
            (spec,) = sr
            # A configured cap flips the fact to WARN (must be able to flag);
            # no cap -> INFO observability. Derived from the mapping so adding a
            # cap later does not break this test.
            capped = s.table in _SENTINEL_MAX_RATES
            assert spec.severity is (Severity.WARN if capped else Severity.INFO)
            assert ("max_rate" in spec.params) == capped
            # PK (DW_EK_<Fact>) is excluded -- it is a real key, never the sentinel.
            assert s.identity_column not in spec.params["columns"]
            assert spec.params["columns"], f"{s.name} sentinel_rate has no columns"


def test_drgkontakt_sentinel_caps_tight_on_always_resolving_loose_on_design_blank():
    """fct.DRGKontakt caps come from the measured baseline: the always-resolving FK
    roles are capped tight (catch a lookup regression); henvisende is left
    observability-only (empty by design on ~57 % somatik + all psyk)."""
    from dqa.config.dwh_subjects import _SENTINEL_MAX_RATES

    caps = _SENTINEL_MAX_RATES["fct.DRGKontakt"]
    assert isinstance(caps, dict)
    # henvisende must NOT be capped — a fixed cap would false-alarm on psyk.
    assert "dw_ek_Organisation_henvisende" not in caps
    # always-resolving roles get a tight cap.
    for col in (
        "dw_ek_Borger",
        "dw_ek_DRGKontaktKlassifikation",
        "dw_ek_Organisation_sygehus",
        "dw_ek_Organisation_kontaktansvar",
        "dw_ek_Dato_ind",
        "dw_ek_Dato_ud",
    ):
        assert caps[col] <= 0.01
    # design-blank roles get headroom above their baseline.
    assert caps["dw_ek_DRGDiagnoseGruppe"] >= 0.15
    assert caps["dw_ek_DRGProcedureGruppe"] >= 0.10


# --- N4: uniqueness refuses ignore_values on a composite grain --------------------


def test_uniqueness_rejects_ignore_values_on_composite_grain():
    resources = SimpleNamespace()  # must not be touched -- guard fires first
    spec = CheckSpecification(
        "uniqueness",
        Severity.ERROR,
        Cadence.DAILY,
        {"grain": "a,b", "ignore_values": ["-1"]},
    )
    with pytest.raises(ValueError, match="single-column grain"):
        CHECK_TYPES["uniqueness"](MagicMock(), _plain_subject(), spec, resources)


def test_uniqueness_allows_composite_grain_without_ignore_values():
    cursor = MagicMock()
    cursor.fetchone.side_effect = [(0,), (5,)]  # 0 dup groups, 5 rows checked
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    spec = CheckSpecification("uniqueness", Severity.ERROR, Cadence.DAILY, {"grain": "a,b"})
    outcome = CHECK_TYPES["uniqueness"](MagicMock(), _plain_subject(), spec, resources)
    assert outcome.passed and outcome.violations == 0


def test_uniqueness_allows_ignore_values_on_single_column_grain():
    cursor = MagicMock()
    cursor.fetchone.side_effect = [(0,), (5,)]
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    spec = CheckSpecification(
        "uniqueness",
        Severity.ERROR,
        Cadence.DAILY,
        {"grain": "identifier_value", "ignore_values": [""]},
    )
    outcome = CHECK_TYPES["uniqueness"](MagicMock(), _plain_subject(), spec, resources)
    assert outcome.passed


# --- uniqueness: explicit deleted_column=None opts OUT of active-row scoping ------


def _soft_delete_subject():
    return DqaSubject(
        name="fhir_encounter",
        track=Track.FHIR,
        table="fhir.Encounter",
        resource_key="mssql_target_staging",
        identity_column="encounter_id",
        deleted_column="dw_is_deleted",
    )


def _run_uniqueness(params):
    cursor = MagicMock()
    cursor.fetchone.side_effect = [(0,), (5,)]
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    spec = CheckSpecification("uniqueness", Severity.ERROR, Cadence.DAILY, params)
    outcome = CHECK_TYPES["uniqueness"](MagicMock(), _soft_delete_subject(), spec, resources)
    return outcome, _all_sql(cursor)


def test_uniqueness_falls_back_to_subject_deleted_column():
    # No deleted_column in params -> the subject's soft-delete column scopes the
    # check to active rows (business-key semantics).
    outcome, sql = _run_uniqueness({"grain": "identifier_value"})
    assert "[dw_is_deleted] IS NULL OR [dw_is_deleted] <> 1" in sql
    assert outcome.extra["active_only"] is True


def test_uniqueness_explicit_none_enforces_strict_all_rows():
    # Explicit deleted_column=None -> STRICT uniqueness over all rows (the PK /
    # resource-id grain case), even though the subject declares a soft-delete column.
    outcome, sql = _run_uniqueness({"grain": "encounter_id", "deleted_column": None})
    assert "dw_is_deleted" not in sql
    assert outcome.extra["active_only"] is False


# --- replay wiring --------------------------------------------------------------


def test_every_replayspec_entity_has_dfm_replay_assets():
    """A ReplaySpec whose entity is missing from replay._DFM_ASSETS only fails
    the day an operator actually runs the remediation job -- catch it here."""
    from dqa.config.fhir_subjects import FHIR_SUBJECTS
    from dqa.remediation.replay import _DFM_ASSETS

    entities = {s.replay.entity for s in FHIR_SUBJECTS if s.replay is not None}
    assert entities <= set(_DFM_ASSETS), entities - set(_DFM_ASSETS)


def test_capture_replay_matches_the_subjects_replay_filter_column():
    """Every capture_replay check sits on a subject whose ReplaySpec.filter_column is
    the check's source_key."""
    from dqa.config.fhir_subjects import FHIR_SUBJECTS

    capturing = [
        (s, spec)
        for s in FHIR_SUBJECTS
        for spec in s.checks
        if spec.check_type == "archive_fhir_reconciliation" and spec.params.get("capture_replay")
    ]
    assert capturing, "no capture_replay check found: the scan is broken"
    for s, spec in capturing:
        assert s.replay is not None, s.name
        assert spec.params["source_key"] == s.replay.filter_column, s.name


def test_careplan_server_reconciliation_scopes_to_live_rows():
    """The check must not re-count what the cleanup already retired.

    dqa_fhir_server_cleanup(entity="care_plan") soft-deletes rows in BOTH
    fhir.CarePlan and fhir.CarePlan_Activity on the parent careplan_id and bumps
    dw_timestamp_update so the DSO sync carries it on. With deleted_column=None
    the reconciliation treats every row as live, so those same rows keep counting
    as stale_in_flat and the check can never go green after a cleanup.
    """
    from dqa.config.fhir_subjects import FHIR_SUBJECTS
    from dqa.remediation.fhir_server_cleanup import _ENTITIES

    subjects = {s.name: s for s in FHIR_SUBJECTS}
    cleanup_targets = {t["flat"] for t in _ENTITIES["care_plan"]["targets"]}
    assert cleanup_targets == {"[fhir].[CarePlan]", "[fhir].[CarePlan_Activity]"}

    for name in ("fhir_careplan", "fhir_careplan_activity"):
        specs = [s for s in subjects[name].checks if s.check_type == "fhir_server_reconciliation"]
        assert len(specs) == 1, name
        # Absent means the check's own default, which is "dw_is_deleted".
        assert specs[0].params.get("deleted_column", "dw_is_deleted") == "dw_is_deleted", name
        assert specs[0].params["resource_table"] == "careplan", name


def test_cleanup_entities_cover_all_is_deleted_tables():
    """Every fhir.* table carrying dw_is_deleted must be reachable by the cleanup.

    Derived from the base DDL rather than a hardcoded list, so adding a
    flag-bearing table without wiring an entity fails here instead of leaving a
    table whose soft-delete flag nothing can ever set.
    """
    import re
    from pathlib import Path

    from dqa.remediation.fhir_server_cleanup import _ENTITIES

    ddl = (
        Path(__file__).parents[2] / "infrastructure" / "ddl" / "tables" / "fhir" / "01_tables.sql"
    ).read_text()

    starts = [
        (m.group(1), m.start()) for m in re.finditer(r"CREATE TABLE \[fhir\]\.\[(\w+)\]\s*\(", ddl)
    ]
    with_flag = set()
    for i, (name, pos) in enumerate(starts):
        stop = starts[i + 1][1] if i + 1 < len(starts) else len(ddl)
        if "[dw_is_deleted]" in ddl[pos:stop]:
            with_flag.add(f"[fhir].[{name}]")

    covered = {t["flat"] for e in _ENTITIES.values() for t in e["targets"]}
    assert with_flag - covered == set(), (
        f"fhir.* tables carry dw_is_deleted but no cleanup entity targets them: "
        f"{sorted(with_flag - covered)}"
    )
    assert (
        covered - with_flag == set()
    ), f"cleanup targets tables that have no dw_is_deleted column: {sorted(covered - with_flag)}"

    # Every target keys on a resource id and the uniform flag column.
    for entity, spec in _ENTITIES.items():
        assert spec["resource_table"].islower() and "_" not in spec["resource_table"], (
            f"{entity}: resource_table must be the lowercased one-word FHIR "
            f"resource type (the Aidbox table), got {spec['resource_table']!r}"
        )
        for t in spec["targets"]:
            assert t["deleted"] == "dw_is_deleted", (entity, t)

    # Spot-check the child-grain wiring: child tables diff on the PARENT resource id.
    patient_flats = [t["flat"] for t in _ENTITIES["patient"]["targets"]]
    assert patient_flats == ["[fhir].[Patient]", "[fhir].[Patient_Address]"]
    assert {t["id"] for t in _ENTITIES["patient"]["targets"]} == {"patient_id"}
    assert {t["id"] for t in _ENTITIES["service_request"]["targets"]} == {"service_request_id"}
    # Aidbox tables are the lowercased resource type (one word).
    assert _ENTITIES["service_request"]["resource_table"] == "servicerequest"


def test_org_location_server_recon_now_fixable():
    from dqa.config.fhir_subjects import FHIR_SUBJECTS

    by_name = {s.name: s for s in FHIR_SUBJECTS}
    for name in ("fhir_organization", "fhir_location"):
        s = by_name[name]
        # dw_is_deleted added by migration 20260702 -> subject scoped + cleanup wired,
        # so the server reconciliation is no longer detection-only WARN.
        assert s.deleted_column == "dw_is_deleted", name
        (recon,) = (c for c in s.checks if c.check_type == "fhir_server_reconciliation")
        assert recon.severity is Severity.ERROR, name
        assert recon.params["deleted_column"] == "dw_is_deleted", name


# --- arc sensor weekday gate: fires for Saturday's base run only ------------------


def _business_weekday_of(start_dt):
    from dqa.sensors import _business_date
    from utils.business_time import DW_TIMEZONE

    ctx = MagicMock()
    ctx.dagster_run.run_id = "run-1"
    ctx.instance.get_run_record_by_id.return_value = SimpleNamespace(
        start_time=start_dt.replace(tzinfo=DW_TIMEZONE).timestamp()
    )
    return _business_date(ctx).weekday()


def test_business_date_anchors_to_the_run_record():
    from datetime import datetime

    # 2026-07-04 is a Saturday, 2026-07-02 a Thursday -- the business day comes from
    # the monitored run's OWN start time, not from when the daemon processes it.
    assert _business_weekday_of(datetime(2026, 7, 4, 6, 0)) == 5  # Saturday
    assert _business_weekday_of(datetime(2026, 7, 2, 6, 0)) == 3  # Thursday


def test_arc_sensor_spec_is_weekly_only():
    from dqa.sensors import DQA_AFTER_ETL_SENSOR_SPECS

    arc = next(s for s in DQA_AFTER_ETL_SENSOR_SPECS if s["name"] == "dqa_arc_ifdb_after_archive")
    # Weekly-only: no daily job, and the arc weekly job is requested (the builder
    # gates weekly_jobs to Saturday, so the heavy cross-DB recon stays weekly even
    # though the base job succeeds daily).
    assert arc["daily_job"] is None
    assert "dqa_arc_ifdb_weekly_job" in arc["weekly_jobs"]
    # Every other pipeline DOES have a daily job. udredningsret joins them: its
    # section-9 subjects are all DAILY because the tables only change per publish
    # (dqa/config/udredningsret_subjects.py), so a weekly-only spec would leave
    # them waiting for a publish that happened to land on a Saturday.
    daily = {s["name"] for s in DQA_AFTER_ETL_SENSOR_SPECS if s["daily_job"]}
    assert daily == {
        "dqa_fhir_after_etl",
        "dqa_erp_daily_after_dfm",
        "dqa_drg_after_publish",
        "dqa_haiba_after_publish",
        "dqa_udredningsret_after_publish",
    }


# --- arc remediation: replay and soft-delete of source_archive_reconciliation gaps ------


def test_arc_replay_assets_are_an_ext_asset_and_the_archive_merged_from_it():
    """A wrong replay asset name only fails the day an operator runs dqa_arc_remediation."""
    from definitions import defs
    from dqa.config import ALL_SUBJECTS

    graph = defs.resolve_asset_graph()
    replays = [s.replay for s in ALL_SUBJECTS if s.replay is not None and s.replay.ext_asset]
    assert replays, "no arc subject declares replay assets -- scanner is broken"
    for rp in replays:
        ext_key = dg.AssetKey(rp.ext_asset)
        arc_key = dg.AssetKey(rp.arc_asset)
        assert graph.has(ext_key) and graph.has(arc_key), rp.entity
        assert ext_key in graph.get(arc_key).parent_keys, rp.entity


def test_arc_remediation_composite_keys_match_the_queue_form():
    """Location's (OBJECT_ID, PERIOD_START): the source lookup normalizes the Oracle
    NUMBER and stringifies the DATE exactly as the check queued them, filters on the
    first column only, and the soft-delete matches BOTH columns."""
    import datetime as dt

    from dqa.config.arc_subjects import ARC_SUBJECTS
    from dqa.remediation.arc_remediation import _in_source, _soft_delete
    from dqa.remediation.capture import join_arc_key

    subject = next(s for s in ARC_SUBJECTS if s.name == "arc_ifdb_location")
    params = subject.checks[0].params
    queued = [join_arc_key(["100014109707", "2026-01-02 03:04:05"]), join_arc_key(["7", "x"])]

    source_cursor = MagicMock()
    source_cursor.fetchall.return_value = [
        (100014109707.0, dt.datetime(2026, 1, 2, 3, 4, 5)),
        (100014109707.0, dt.datetime(2025, 5, 6, 0, 0, 0)),
        (7.0, None),
    ]
    found = _in_source(source_cursor, params, queued, 1000)
    assert queued[0] in found and queued[1] not in found
    lookup = str(source_cursor.execute.call_args.args[0])
    assert re.search(r"WHERE\s+OBJECT_ID\s+IN\s*\(\s*'100014109707'\s*,\s*'7'\s*\)\s*$", lookup)

    staging_cursor = MagicMock()
    _soft_delete(staging_cursor, subject, params, [queued[0]], 1000)
    update = str(staging_cursor.execute.call_args.args[0])
    assert re.search(r"\(\s*'100014109707'\s*,\s*'2026-01-02 03:04:05'\s*\)", update)
    assert re.search(r"\[OBJECT_ID\]\s*=\s*\w+\.\w+\s+AND\s+\w+\.\[PERIOD_START\]\s*=", update)


@pytest.mark.parametrize(
    ("dialect", "probe"),
    [("oracle", "WHERE ROWNUM = 1"), ("mssql", "SELECT TOP 1 1 FROM")],
)
def test_arc_remediation_empty_source_probe_speaks_the_source_dialect(dialect, probe):
    from dqa.remediation.arc_remediation import _source_is_empty

    cursor = MagicMock()
    cursor.fetchone.return_value = None
    assert _source_is_empty(cursor, {"source_table": "S.T", "dialect": dialect})
    assert probe in str(cursor.execute.call_args.args[0])


def test_capture_oracle_gaps_enqueues_under_arc_entity():
    from dqa.config.arc_subjects import ARC_SUBJECTS
    from dqa.remediation.capture import capture_source_archive_reconciliation_gaps

    subject = next(s for s in ARC_SUBJECTS if s.name == "arc_ifdb_encounter")
    cursor = MagicMock()
    cursor.fetchone.return_value = (3,)  # under the guard -> MERGE path
    resources = SimpleNamespace(mssql_target_staging=_make_resource(cursor))
    capture_source_archive_reconciliation_gaps(
        MagicMock(),
        subject,
        resources,
        gap_source="FROM (SELECT k0 FROM ##stg) s WHERE NOT EXISTS (...)",
        key_expr="s.k0",
        target="IFDB.ENCOUNTER",
    )
    sql = _all_sql(cursor)
    assert "MERGE [dqa].[RemediationQueue]" in sql
    assert "'source_archive_reconciliation'" in sql  # reference_column
    assert "'arc_ifdb_encounter'" in sql  # replay_entity namespace
    assert "'IFDB.ENCOUNTER'" in sql  # target


# --- source_archive_reconciliation: source-generic (dialect / source_resource / flow-start)


def _run_archive_recon(params, *, source_resource_key, flow_start="2026-07-04 06:00:00"):
    """Run source_archive_reconciliation with scripted cursors; all diff counts are zero."""
    staging_cursor = MagicMock()
    # flow-start row, (source_count, within), missing, (arc_total, extra, stale)
    staging_cursor.fetchone.side_effect = [(flow_start,), (10, 10), (0,), (10, 0, 0)]
    source_cursor = MagicMock()
    source_cursor.fetchmany.side_effect = [[(123.0, 1)], []]  # one key row, then done
    resources = SimpleNamespace(
        mssql_target_staging=_make_resource(staging_cursor),
        **{source_resource_key: _make_resource(source_cursor)},
    )
    subject = DqaSubject(
        name="arc_x",
        track=Track.ARCHIVE,
        table="arc.x_tbl",
        resource_key="mssql_target_staging",
        identity_column=params["key_columns"][0],
    )
    spec = CheckSpecification(
        "source_archive_reconciliation", Severity.ERROR, Cadence.WEEKLY, params
    )
    outcome = CHECK_TYPES["source_archive_reconciliation"](MagicMock(), subject, spec, resources)
    return outcome, staging_cursor, source_cursor


def test_source_archive_reconciliation_mssql_dialect():
    params = {
        "source_table": "dbo.Finanspostering",
        "key_columns": ["RECID"],
        "deleted_column": "dw_is_deleted",
        "dialect": "mssql",
        "source_resource": "sydax_mssql",
        "flow_start_bound_column": "ModifiedDateTime",
        "flow_start_state": ["dfm", "sydax_flow_start"],
    }
    outcome, staging_cursor, source_cursor = _run_archive_recon(
        params, source_resource_key="sydax_mssql"
    )
    assert outcome.passed and outcome.extra["dialect"] == "mssql"
    # Flow-start read from the PARAMETERIZED DFMState row, not the IFDB one.
    fs_call = staging_cursor.execute.call_args_list[0]
    assert fs_call.args[1] == ("dfm", "dfm", "sydax_flow_start")
    # Source-side bound uses the T-SQL literal, not Oracle's TO_DATE...
    osql = str(source_cursor.execute.call_args_list[0].args[0])
    assert "CONVERT(DATETIME2, '2026-07-04 06:00:00', 120)" in osql
    assert "TO_DATE" not in osql
    # ...and the mssql default does NOT Oracle-normalize keys: str(123.0) survives.
    batch = staging_cursor.bulkcopy.call_args.args[1]
    assert batch == [("123.0", 1)]


def test_source_archive_reconciliation_oracle_defaults_preserved():
    params = {
        "source_table": "IFDB.ENCOUNTER",
        "key_columns": ["OBJECT_ID"],
        "deleted_column": "dw_is_deleted",
        "flow_start_bound_column": "EPJI_MODIFICATION_DATETIME",
        # dialect / source_resource / flow_start_state omitted -> IFDB Oracle defaults
    }
    outcome, staging_cursor, source_cursor = _run_archive_recon(
        params, source_resource_key="ifdb_oracle"
    )
    assert outcome.passed and outcome.extra["dialect"] == "oracle"
    fs_call = staging_cursor.execute.call_args_list[0]
    assert fs_call.args[1] == ("dfm", "dfm", "ifdb_flow_start")
    osql = str(source_cursor.execute.call_args_list[0].args[0])
    assert "TO_DATE('2026-07-04 06:00:00', 'YYYY-MM-DD HH24:MI:SS')" in osql
    # Oracle default normalizes *_ID key columns: 123.0 -> '123' (NUMBER artifact).
    batch = staging_cursor.bulkcopy.call_args.args[1]
    assert batch == [("123", 1)]


def test_source_archive_reconciliation_rejects_unknown_dialect():
    resources = SimpleNamespace()  # must not be touched -- validation fires first
    subject = DqaSubject(
        name="arc_x",
        track=Track.ARCHIVE,
        table="arc.x_tbl",
        resource_key="mssql_target_staging",
        identity_column="RECID",
    )
    spec = CheckSpecification(
        "source_archive_reconciliation",
        Severity.ERROR,
        Cadence.WEEKLY,
        {"source_table": "dbo.X", "key_columns": ["RECID"], "dialect": "postgres"},
    )
    with pytest.raises(ValueError, match="unknown dialect"):
        CHECK_TYPES["source_archive_reconciliation"](MagicMock(), subject, spec, resources)


def test_arc_subjects_pin_ifdb_oracle_and_flow_start_state():
    from dqa.config.arc_subjects import ARC_SUBJECTS
    from DSI.oracle.ifdb_extract import IFDB_EPJ_CEILING, IFDB_TRANSFER_CEILING

    for s in ARC_SUBJECTS:
        (spec,) = s.checks
        assert spec.check_type == "source_archive_reconciliation"
        assert spec.params["dialect"] == "oracle"
        assert spec.params["source_resource"] == "ifdb_oracle"
        assert spec.params["source_resource"] in spec.requires
        # Subjects whose extract sets upper_bound_column carry the flow-start
        # row; everything else is reconciled unbounded and must be listed below.
        #
        # Two reasons to land in the allow-list, and they are NOT equivalent:
        #   1. full-load tables (Location + the two receiver tables) — the whole
        #      table is re-streamed on every scheduled run. Verify the row count
        #      before adding one; see the decision rule in
        #      docs/guides/2026-08-07_condition_arkivmigrering_rollout.md.
        #   2. inner-join-delta children — bounded by the PARENT's timestamp, so
        #      the nightly cost follows the change volume. They are unbounded for
        #      DQA only because their delta expression is alias-qualified.
        if "flow_start_bound_column" in spec.params:
            assert spec.params["flow_start_state"] in (
                list(IFDB_TRANSFER_CEILING),
                list(IFDB_EPJ_CEILING),
            ), s.name
        else:
            assert s.name in {
                "arc_ifdb_location",
                "arc_ifdb_diagnose_tillaegskode",
                "arc_ifdb_pas_diagnose_encounter_ref",
                "arc_ifdb_pas_diagnose_tillaegskode",
                "arc_ifdb_pas_diagnose_henvisning_ref",
                "arc_ifdb_adm_procedure_suppl_codes",
                "arc_ifdb_aktivitetsudfoerelse_speciale",
                # BOM has no JOB_LOG flow-start at all, so the whole family is
                # reconciled unbounded (checkpoints are stamped with server time).
                "arc_bom_ifdb_aftale",
                "arc_bom_ifdb_ressource",
                "arc_bom_ifdb_aftaleressourcedeltager",
                "arc_bom_ifdb_patientinfo",
                "arc_bom_ifdb_orgenhed_sor",
                # Senge og kapacitet. Grund 1 (full load) — rækkeantal målt mod
                # kilden 2026-08-28: disponible 1.266, normerede 379,
                # absence 78.951.
                "arc_ifdb_sengeenhed_disponible",
                "arc_ifdb_sengeenhed_normerede",
                "arc_ifdb_absence",
            }, s.name


def test_arc_subject_inline_source_exposes_its_flow_start_bound_column():
    """A join view without the bound column fails the weekly reconciliation in Oracle."""
    from dqa.config.arc_subjects import ARC_SUBJECTS

    for s in ARC_SUBJECTS:
        (spec,) = s.checks
        bound_column = spec.params.get("flow_start_bound_column")
        source_table = spec.params["source_table"]
        if bound_column and source_table.startswith("("):
            select_list = source_table.split(" FROM ", 1)[0]
            assert bound_column in select_list, s.name


def test_source_archive_reconciliation_commits_staging_before_capture():
    # Regression (local Encounter hang): the capture reads the ##staging temp from
    # its OWN connection. Autocommit is off, so unless the staging transaction
    # (INSERTs + CREATE CLUSTERED INDEX) is committed first, that cross-session
    # read blocks on the index's Sch-M lock FOREVER (no lock timeout).
    from dqa.model import ReplaySpec

    staging_cursor = MagicMock()
    # no flow-start bound configured -> (source_count, within), missing=5, extra triple
    staging_cursor.fetchone.side_effect = [(10, 10), (5,), (10, 0, 0)]
    staging_cursor.fetchall.return_value = []  # missing-key examples
    conn = MagicMock()
    conn.cursor.return_value = staging_cursor
    cm = MagicMock()
    cm.__enter__ = MagicMock(return_value=conn)
    cm.__exit__ = MagicMock(return_value=False)
    staging = MagicMock()
    staging.get_connection.return_value = cm

    source_cursor = MagicMock()
    source_cursor.fetchmany.side_effect = [[(1.0, 1)], []]
    resources = SimpleNamespace(
        mssql_target_staging=staging, ifdb_oracle=_make_resource(source_cursor)
    )
    subject = DqaSubject(
        name="arc_ifdb_encounter",
        track=Track.ARCHIVE,
        table="arc.ifdb_encounter",
        resource_key="mssql_target_staging",
        identity_column="OBJECT_ID",
        replay=ReplaySpec(
            "OBJECT_ID",
            "arc_ifdb_encounter",
            "OBJECT_ID",
            ext_asset="ext_ifdb_encounter",
            arc_asset="arc_encounter_ifdb",
        ),
    )
    spec = CheckSpecification(
        "source_archive_reconciliation",
        Severity.ERROR,
        Cadence.WEEKLY,
        {
            "source_table": "IFDB.ENCOUNTER",
            "key_columns": ["OBJECT_ID"],
            "deleted_column": "dw_is_deleted",
            "capture_remediation": True,
        },
    )
    commits_when_captured = []
    with patch(
        "dqa.remediation.capture.capture_source_archive_reconciliation_gaps",
        side_effect=lambda *a, **k: commits_when_captured.append(conn.commit.call_count),
    ):
        outcome = CHECK_TYPES["source_archive_reconciliation"](
            MagicMock(), subject, spec, resources
        )
    # Commit #1 releases the CREATE TABLE schema lock (for bulkcopy's connection);
    # commit #2 must land AFTER the index build and BEFORE the capture runs.
    assert commits_when_captured == [2]
    assert not outcome.passed and outcome.extra["missing_in_arc"] == 5


def test_arc_replay_ids_config_passes_run_mode_validation():
    # Regression: the arc MERGE op was given {"mode": "ids", "advance_checkpoint":
    # False} -- RunModeConfig's pydantic validator rejects mode='ids' without the
    # id-filter fields, failing the child run before the op body even executed.
    # Construct the REAL RunModeConfig to exercise the validation layer.
    from core.dfm_config import RunModeConfig
    from dqa.remediation.arc_remediation import _ids_config

    rm = RunModeConfig(**_ids_config("l.OBJECT_ID", ["1", "2"]))  # must not raise
    assert rm.mode == "ids"
    assert rm.id_filter_column == "l.OBJECT_ID"
    assert rm.id_filter_values == ["1", "2"]
    # Checkpoint untouched -- explicitly, not just by ids-mode default.
    assert rm.advance_checkpoint is False and rm.should_advance_checkpoint is False
