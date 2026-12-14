# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The portion sensor: the next portion of the store rebuild as soon as the previous one ends."""

from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest
from sensors import sfi_consumers_absent_finish_sensor as module
from utils.business_time import DW_TIMEZONE

pytestmark = pytest.mark.unit

_PAUSE_START = datetime.combine(
    datetime(2026, 12, 8).date(), module._PAUSE_WINDOW[0], tzinfo=DW_TIMEZONE
)
_AFTERNOON = _PAUSE_START - timedelta(hours=6)
_NIGHT_CHAIN = _PAUSE_START + timedelta(minutes=1)
_JOB = "sfi_consumers_absent_finish_job"


class _Instance:
    def __init__(self, *runs):
        self.runs = list(runs)

    def get_runs(self, filters=None, limit=None):
        return self.runs[:limit]


def _evaluate(now=None, instance=None):
    return module.evaluate(instance or _Instance(), now or _AFTERNOON, object(), job_name=_JOB)


def _quiet(monkeypatch, **active):
    for name in (
        "sfi_store_rebuild_run_in_progress",
        "daily_run_in_progress",
        "full_load_in_progress",
        "history_run_in_progress",
    ):
        run = active.get(name)
        monkeypatch.setattr(module, name, lambda _i, run=run: run)
    monkeypatch.setattr(module, "DfmManager", lambda *a: object())
    monkeypatch.setattr(module, "sfi_consumers_absent", lambda dfm: False)


@pytest.mark.parametrize(("pending", "requested"), [(True, True), (False, False)])
def test_a_portion_is_requested_only_while_the_store_is_being_rebuilt(
    monkeypatch, pending, requested
):
    _quiet(monkeypatch)
    monkeypatch.setattr(module, "sfi_store_rebuild_pending", lambda dfm: pending)
    result = _evaluate()
    assert isinstance(result, dg.RunRequest) is requested


@pytest.mark.parametrize(
    "active",
    [
        "sfi_store_rebuild_run_in_progress",
        "daily_run_in_progress",
        "full_load_in_progress",
        "history_run_in_progress",
    ],
)
def test_an_active_run_gives_skip_without_reading_the_rebuild_state(monkeypatch, active):
    _quiet(monkeypatch, **{active: "run-1"})
    monkeypatch.setattr(module, "sfi_store_rebuild_pending", MagicMock(side_effect=AssertionError))
    result = _evaluate()
    assert isinstance(result, dg.SkipReason) and "run-1 is active" in result.skip_message


def test_no_portion_starts_around_the_daily_chain(monkeypatch):
    _quiet(monkeypatch)
    monkeypatch.setattr(module, "sfi_store_rebuild_pending", lambda dfm: True)
    result = _evaluate(_NIGHT_CHAIN)
    assert isinstance(result, dg.SkipReason) and "around the daily chain" in result.skip_message


@pytest.mark.parametrize(
    ("status", "requested"),
    [(dg.DagsterRunStatus.FAILURE, False), (dg.DagsterRunStatus.CANCELED, True)],
)
def test_a_failed_portion_stops_the_sensor_until_one_succeeds(monkeypatch, status, requested):
    _quiet(monkeypatch)
    monkeypatch.setattr(module, "sfi_store_rebuild_pending", lambda dfm: True)
    last = SimpleNamespace(run_id="run-9", status=status)
    result = _evaluate(instance=_Instance(last))
    assert isinstance(result, dg.RunRequest) is requested


def test_no_portion_starts_while_the_release_step_is_under_way(monkeypatch):
    _quiet(monkeypatch)
    monkeypatch.setattr(module, "sfi_store_rebuild_pending", lambda dfm: True)
    monkeypatch.setattr(module, "sfi_consumers_absent", lambda dfm: True)
    result = _evaluate()
    assert isinstance(result, dg.SkipReason) and "release step" in result.skip_message


@pytest.mark.parametrize(
    ("job_name", "found"),
    [
        ("sfi_consumers_absent_finish_job_feature_31699_sfi_store_portioner", True),
        ("sfi_consumers_absent_start_job", False),
    ],
)
def test_a_portion_is_seen_as_active_in_any_code_location(job_name, found):
    from schedules.ifdb_xml_history_schedules import sfi_store_rebuild_run_in_progress

    run = SimpleNamespace(run_id="run-1", job_name=job_name, tags={})
    assert (sfi_store_rebuild_run_in_progress(_Instance(run)) == "run-1") is found
