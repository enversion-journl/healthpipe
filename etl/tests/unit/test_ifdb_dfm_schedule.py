# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""When the daily IFDB schedule starts ifdb_dfm_daily_job, and when it skips.

Bugs these tests catch:
- a run still active at the next night's tick is overtaken, and the two share archive and DSO
- a dead run left in STARTED blocks the schedule every night
- the guard looks at the unpostfixed job on a feature location
- the run starts beside an active cpr_ingest_job, or a long CPR run costs the night's run
- a later tick starts the night's run a second time, or retries a failed one
- a Europe/Copenhagen time reaches the run storage, which reads it as UTC
"""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import dagster as dg
import pytest
from schedules.ifdb_dfm_schedules import (
    DAILY_START_HOUR,
    TICK_MINUTES,
    ifdb_dfm_daily_schedule,
)
from utils.business_time import DW_TIMEZONE

pytestmark = pytest.mark.unit

_DAILY = "ifdb_dfm_daily_job_feature_x"
_CPR = "cpr_ingest_job_feature_x"
_TICKS = [
    datetime(2026, 11, 25, DAILY_START_HOUR, minute, tzinfo=DW_TIMEZONE) for minute in TICK_MINUTES
]
_FIRST, _MIDDLE, _LAST = _TICKS[0], _TICKS[1], _TICKS[-1]
_DAY = timedelta(days=1)
_STARTED = dg.DagsterRunStatus.STARTED


def _run(job_name: str, status: dg.DagsterRunStatus, created: datetime) -> SimpleNamespace:
    """A run as the run storage holds it: the creation time is naive UTC."""
    return SimpleNamespace(
        job_name=job_name, status=status, created=created.astimezone(UTC).replace(tzinfo=None)
    )


def _run_records(runs: list[SimpleNamespace]):
    def get_run_records(self, filters: dg.RunsFilter, limit: int | None = None):
        # SqlRunStorage drops the offset of created_after without converting it.
        created_after = filters.created_after and filters.created_after.replace(tzinfo=None)
        return [
            run
            for run in runs
            if run.job_name == filters.job_name
            and (not filters.statuses or run.status in filters.statuses)
            and (created_after is None or run.created > created_after)
        ][:limit]

    return get_run_records


@pytest.mark.parametrize(
    ("tick", "runs", "expected"),
    [
        pytest.param(_FIRST, [], dg.RunRequest, id="no-runs"),
        pytest.param(
            _FIRST,
            [_run(_DAILY, _STARTED, _FIRST - _DAY)],
            dg.SkipReason,
            id="previous-night-still-running",
        ),
        pytest.param(
            _FIRST,
            [_run(_DAILY, dg.DagsterRunStatus.QUEUED, _FIRST - timedelta(minutes=5))],
            dg.SkipReason,
            id="manual-run-queued",
        ),
        pytest.param(
            _FIRST,
            [_run(_DAILY, _STARTED, _FIRST - 2 * _DAY)],
            dg.RunRequest,
            id="dead-run-two-nights-old",
        ),
        pytest.param(
            _FIRST,
            [_run(_DAILY, dg.DagsterRunStatus.SUCCESS, _FIRST - _DAY)],
            dg.RunRequest,
            id="previous-night-finished",
        ),
        pytest.param(
            _FIRST,
            [_run("ifdb_dfm_daily_job", _STARTED, _FIRST - timedelta(hours=1))],
            dg.RunRequest,
            id="other-location",
        ),
        pytest.param(
            _FIRST,
            [_run(_CPR, _STARTED, _FIRST - timedelta(hours=1))],
            dg.SkipReason,
            id="cpr-running-at-first-tick",
        ),
        pytest.param(
            _MIDDLE,
            [_run(_CPR, _STARTED, _FIRST - timedelta(hours=1))],
            dg.SkipReason,
            id="cpr-running-at-middle-tick",
        ),
        pytest.param(
            _LAST,
            [_run(_CPR, _STARTED, _FIRST - timedelta(hours=1))],
            dg.RunRequest,
            id="cpr-running-at-last-tick",
        ),
        pytest.param(
            _MIDDLE,
            [_run(_CPR, dg.DagsterRunStatus.SUCCESS, _FIRST - timedelta(hours=1))],
            dg.RunRequest,
            id="middle-tick-after-cpr-finished",
        ),
        pytest.param(
            _MIDDLE,
            [_run(_DAILY, dg.DagsterRunStatus.FAILURE, _FIRST + timedelta(seconds=5))],
            dg.SkipReason,
            id="night-run-already-started",
        ),
        pytest.param(
            _MIDDLE,
            [_run(_DAILY, dg.DagsterRunStatus.SUCCESS, _FIRST - timedelta(minutes=30))],
            dg.RunRequest,
            id="manual-run-finished-before-the-night",
        ),
    ],
)
def test_when_the_schedule_starts_the_daily_run(monkeypatch, tick, runs, expected):
    monkeypatch.setenv("DAGSTER_BRANCH_POSTFIX", "feature-x")
    with dg.instance_for_test() as instance:
        monkeypatch.setattr(type(instance), "get_run_records", _run_records(runs))
        with dg.build_schedule_context(instance=instance, scheduled_execution_time=tick) as context:
            result = ifdb_dfm_daily_schedule(context)

    assert isinstance(result, expected)
