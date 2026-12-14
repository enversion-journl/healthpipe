# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Tests for the DRG publish sensor.

Run before ``ifdb_dfm_daily_job``, the publish resolves CPRs against a
dim.Borger without the night's stub patients and ships dw_ek_Borger = -1 to
DSO. The sensor is deliberately not gated on a delivery (see its module
docstring), and these tests pin that it keeps firing every night — except while
an ingest queue of its own code location is in progress, when a publish would
set its checkpoints above arc rows the queue has yet to write.
"""

import json
from types import SimpleNamespace

import dagster as dg
import pytest
from schedules.drg_schedules import LEVERANCETYPE_TAG, QUEUE_TAG, queue_in_progress
from sensors.drg_publish_sensor import build_run_request, evaluate

pytestmark = pytest.mark.unit

PUBLISH_JOB = "drg_publish_job"


def test_one_publish_per_nightly_success():
    """The run_key dedupes a retried tick for the SAME success..."""
    assert build_run_request(PUBLISH_JOB, "run-abc").run_key == (
        build_run_request(PUBLISH_JOB, "run-abc").run_key
    )


def test_a_later_night_publishes_again():
    """...but must NOT dedupe across nights: the nightly re-run is what
    re-resolves contacts left at dw_ek_Borger = -1."""
    first = build_run_request(PUBLISH_JOB, "run-1").run_key
    second = build_run_request(PUBLISH_JOB, "run-2").run_key

    assert first != second


_MAANED = "drg_ingest_somatik_maaned_job"
_UGE = "drg_ingest_somatik_uge_job"
_STARTED = dg.DagsterRunStatus.STARTED
_SUCCESS = dg.DagsterRunStatus.SUCCESS


def _instance(*runs: tuple[str, str, dg.DagsterRunStatus, list]) -> SimpleNamespace:
    """Runs oldest first, as (job, leverancetype, status, units left in the queue)."""

    def get_run_records(filters: dg.RunsFilter, limit: int | None = None):
        newest_first = [
            SimpleNamespace(
                create_timestamp=created,
                dagster_run=SimpleNamespace(status=status, tags={QUEUE_TAG: json.dumps(left)}),
            )
            for created, (job_name, leverancetype, status, left) in reversed(list(enumerate(runs)))
            if filters.job_name == job_name and filters.tags == {LEVERANCETYPE_TAG: leverancetype}
        ]
        return newest_first[:limit]

    return SimpleNamespace(get_run_records=get_run_records)


@pytest.mark.parametrize(
    ("runs", "expected"),
    [
        pytest.param([], False, id="no-queue-runs"),
        pytest.param([(_MAANED, "DRG", _STARTED, [])], True, id="last-unit-running"),
        pytest.param([(_MAANED, "DRG", _SUCCESS, [["T26", "U"]])], True, id="between-two-units"),
        pytest.param([(_UGE, "DRG", _SUCCESS, [])], False, id="queue-walked"),
        pytest.param(
            [(_MAANED, "DRG", dg.DagsterRunStatus.FAILURE, [["T26", "U"]])],
            False,
            id="queue-halted",
        ),
        pytest.param(
            [(_MAANED, "DRG", _STARTED, [["T26", "U"]]), (_UGE, "DRG", _SUCCESS, [])],
            False,
            id="only-the-newest-run-counts",
        ),
        pytest.param(
            [(_UGE, "DRG", _SUCCESS, []), (_MAANED, "DRG", _STARTED, [["T26", "U"]])],
            True,
            id="newest-run-is-on-the-first-job",
        ),
        pytest.param([(_MAANED, "DRGPSYK", _STARTED, [])], False, id="other-leverancetype"),
    ],
)
def test_a_queue_is_in_progress_until_its_last_unit_has_ended(runs, expected):
    assert queue_in_progress(_instance(*runs), "DRG", [_MAANED, _UGE]) is expected


@pytest.mark.parametrize(
    ("runs", "expected"),
    [
        pytest.param(
            [(f"{_MAANED}_feature_x", "DRG", _STARTED, [])], dg.SkipReason, id="queue-in-progress"
        ),
        pytest.param(
            [(f"{_MAANED}_feature_x", "DRG", _SUCCESS, [])], dg.SensorResult, id="queue-walked"
        ),
        pytest.param(
            [(_MAANED, "DRG", _STARTED, [])], dg.SensorResult, id="queue-of-other-code-location"
        ),
    ],
)
def test_the_sensor_publishes_only_when_no_queue_is_in_progress(monkeypatch, runs, expected):
    monkeypatch.setenv("DAGSTER_BRANCH_POSTFIX", "feature-x")
    context = SimpleNamespace(
        instance=_instance(*runs),
        dagster_run=SimpleNamespace(run_id="run-abc", job_name="dwh_borger_keys_job"),
        log=SimpleNamespace(info=lambda message: None),
    )

    result = evaluate(context, publish_job_name=PUBLISH_JOB, run_status=dg.DagsterRunStatus.FAILURE)
    assert isinstance(result, expected)


def test_the_publish_sensors_read_no_warehouse():
    """Not gated on a delivery means no warehouse read: a resource requirement would mean a
    delivery gate had been reintroduced."""
    import definitions

    sensors = [
        sensor
        for sensor in definitions.postfixed_sensors
        if [t.job_name for t in sensor.targets] == [PUBLISH_JOB]
    ]
    assert sensors
    assert all(sensor.required_resource_keys == frozenset() for sensor in sensors)
