# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Tests for the completion marker sensor.

The datamart reader starts a load when the marker moves, so the sensor must
write once per successful run and must not lose a run whose write failed. The
reader builds on dim.Dato, so the marker must not move before the midnight
refresh of dim.Dato for the day the reader serves.
"""

import logging
from contextlib import contextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace

import dagster as dg
import pytest
from schedules.ifdb_dfm_schedules import DAILY_START_HOUR
from sensors.completion_marker_sensor import evaluate
from utils.business_time import DW_TIMEZONE

pytestmark = pytest.mark.unit

JOB = "ifdb_dfm_daily_job"
DATO_JOB = "dim_dato_daily_job"
MARKER = "basismodel_daily"

_MIDNIGHT = datetime(2026, 11, 25, tzinfo=DW_TIMEZONE)
_NEXT_MIDNIGHT = _MIDNIGHT + timedelta(days=1)
_NIGHT_START = _MIDNIGHT.replace(hour=DAILY_START_HOUR)


class FakeStaging:
    """Holds the marker rows; fails the next ``fail_next`` writes."""

    def __init__(self):
        self.rows: dict[str, tuple] = {}
        self.writes = 0
        self.fail_next = 0

    @contextmanager
    def get_connection(self):
        yield SimpleNamespace(cursor=lambda: FakeCursor(self), commit=lambda: None)


class FakeCursor:
    def __init__(self, db: FakeStaging):
        self._db = db

    def execute(self, _sql, params):
        if self._db.fail_next:
            self._db.fail_next -= 1
            raise ConnectionError("staging unreachable")
        marker_name, completed_at_utc, job_name, run_id = params
        self._db.rows[marker_name] = (completed_at_utc, job_name, run_id)
        self._db.writes += 1

    def close(self):
        pass


class FakeContext:
    def __init__(self):
        self.cursor = None
        self.runs: list[tuple[str, float]] = []
        self.dato_refreshes: list[datetime] = []
        self.log = logging.getLogger("test")
        self.instance = SimpleNamespace(get_run_records=self._latest_success)

    def update_cursor(self, value):
        self.cursor = value

    def _latest_success(self, filters, limit, order_by=None):
        """``runs`` is in creation order, which Dagster sorts by unless told otherwise."""
        assert filters.statuses == [dg.DagsterRunStatus.SUCCESS]
        if filters.job_name == DATO_JOB:
            newest_first = sorted(self.dato_refreshes, reverse=True)
            return [SimpleNamespace(start_time=start.timestamp()) for start in newest_first][:limit]
        assert filters.job_name == JOB
        runs = list(reversed(self.runs))
        if order_by == "end_time":
            runs.sort(key=lambda run: run[1], reverse=True)
        return [
            SimpleNamespace(dagster_run=SimpleNamespace(run_id=run_id), end_time=end_time)
            for run_id, end_time in runs
        ][:limit]


def tick(context, db):
    return evaluate(
        context,
        job_name=JOB,
        marker_name=MARKER,
        dato_job_name=DATO_JOB,
        night_start_hour=DAILY_START_HOUR,
        mssql=db,
    )


@pytest.mark.parametrize(
    ("run_ended", "dato_refreshes", "written"),
    [
        pytest.param(
            _NIGHT_START + timedelta(minutes=50), [_MIDNIGHT], False, id="ended-before-midnight"
        ),
        pytest.param(
            _NIGHT_START + timedelta(minutes=50),
            [_MIDNIGHT, _NEXT_MIDNIGHT],
            True,
            id="ended-before-midnight-and-dato-refreshed-since",
        ),
        pytest.param(
            _NEXT_MIDNIGHT + timedelta(minutes=30),
            [_MIDNIGHT, _NEXT_MIDNIGHT],
            True,
            id="ended-after-midnight",
        ),
        pytest.param(
            _NEXT_MIDNIGHT + timedelta(minutes=30),
            [_MIDNIGHT],
            False,
            id="ended-after-midnight-without-the-night's-dato-refresh",
        ),
        pytest.param(_MIDNIGHT + timedelta(hours=11), [_MIDNIGHT], True, id="daytime-run"),
        pytest.param(_MIDNIGHT + timedelta(hours=11), [], False, id="dato-never-refreshed"),
    ],
)
def test_marker_waits_for_the_dato_refresh_of_the_day_the_reader_serves(
    run_ended, dato_refreshes, written
):
    context, db = FakeContext(), FakeStaging()
    context.runs.append(("run-1", run_ended.timestamp()))
    context.dato_refreshes = dato_refreshes

    assert isinstance(tick(context, db), dg.SkipReason)
    assert (MARKER in db.rows) is written
    assert context.cursor == ("run-1" if written else None)


def test_marker_written_once_per_success_and_retried_after_a_failed_write():
    context, db = FakeContext(), FakeStaging()
    context.dato_refreshes.append(datetime(2023, 11, 17, tzinfo=DW_TIMEZONE))

    assert isinstance(tick(context, db), dg.SkipReason)
    assert db.rows == {}

    context.runs.append(("run-1", 1_700_000_000.0))
    db.fail_next = 1
    with pytest.raises(ConnectionError):
        tick(context, db)
    assert context.cursor is None

    tick(context, db)
    tick(context, db)
    assert db.writes == 1
    completed_at, job_name, run_id = db.rows[MARKER]
    assert (job_name, run_id) == (JOB, "run-1")

    context.runs.append(("run-2", 1_700_086_400.0))
    tick(context, db)
    later_completed_at, _, run_id = db.rows[MARKER]
    assert run_id == "run-2"
    assert (later_completed_at - completed_at).total_seconds() == 86_400

    # A manual run started during the scheduled one and finished first.
    context.runs.append(("run-4-manual", 1_700_090_000.0))
    tick(context, db)
    context.runs.insert(-1, ("run-3-scheduled", 1_700_095_000.0))
    tick(context, db)
    assert db.rows[MARKER][2] == "run-3-scheduled"
