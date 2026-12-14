# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the DRG ingest queue.

Design: docs/source_systems/drg/drg_leverancedetektion_beslutningsnotat.md.

The queue is what serialises the runs of one leverancetype — they share ext
tables — and what makes "U only after every M succeeded" a property of the
order rather than a separate trigger.
"""

import json
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import dagster as dg
import pytest
from core.resources import FileShareResource
from DSI.csv_files.drg import DrgArchiveFile
from schedules import drg_schedules

pytestmark = pytest.mark.unit


def _file(leverancetype="DRG", takstsystem="T26", kadence="M"):
    return DrgArchiveFile(
        path=f"/mnt/{leverancetype}_{takstsystem}_{kadence}",
        leverancetype=leverancetype,
        takstsystem=takstsystem,
        kadence=kadence,
        timestamp=datetime(2026, 8, 18, 11, 45, 49),
    )


class TestQueueOrder:

    def test_one_entry_per_takstsystem_and_cadence(self):
        archives = [
            _file(takstsystem="T24", kadence="M"),
            _file(takstsystem="T25", kadence="M"),
            _file(takstsystem="T26", kadence="M"),
            _file(takstsystem="T26", kadence="U"),
        ]
        assert drg_schedules.build_queue(archives, "DRG") == [
            ["T24", "M"],
            ["T25", "M"],
            ["T26", "M"],
            ["T26", "U"],
        ]

    def test_cadence_less_files_queue_as_monthly(self):
        archives = [_file(takstsystem="T24", kadence=None)]
        assert drg_schedules.build_queue(archives, "DRG") == [["T24", "M"]]

    def test_queues_are_per_leverancetype(self):
        archives = [
            _file(leverancetype="DRG", takstsystem="T26", kadence="M"),
            _file(leverancetype="DRGPSYK", takstsystem="T26", kadence="M"),
        ]
        assert drg_schedules.build_queue(archives, "DRG") == [["T26", "M"]]
        assert drg_schedules.build_queue(archives, "DRGPSYK") == [["T26", "M"]]


class TestRunRequest:
    def test_carries_the_unit_as_run_config_and_the_rest_as_a_tag(self):
        request = drg_schedules.queue_run_request(
            "DRG", ["T26", "M"], [["T26", "U"]], date(2026, 8, 18)
        )
        ops = request.run_config["ops"]
        assert list(ops) == ["ext_drg"]
        assert ops["ext_drg"]["config"] == {"kadence": "M", "takstsystemer": ["T26"]}
        assert json.loads(request.tags[drg_schedules.QUEUE_TAG]) == [["T26", "U"]]
        assert request.tags[drg_schedules.LEVERANCETYPE_TAG] == "DRG"
        # The unit is tagged so it is visible in the UI and readable by the
        # sensors without digging the postfixed op key out of the run config.
        assert request.tags[drg_schedules.UNIT_TAG] == "T26/M"

    def test_run_key_is_unique_per_unit_and_day(self):
        """Two ticks the same day must not launch the same unit twice; the next
        day must be able to."""
        first = drg_schedules.queue_run_request("DRG", ["T26", "M"], [], date(2026, 8, 18))
        same = drg_schedules.queue_run_request("DRG", ["T26", "M"], [], date(2026, 8, 18))
        other_unit = drg_schedules.queue_run_request("DRG", ["T25", "M"], [], date(2026, 8, 18))
        next_day = drg_schedules.queue_run_request("DRG", ["T26", "M"], [], date(2026, 8, 19))

        assert first.run_key == same.run_key
        assert first.run_key != other_unit.run_key
        assert first.run_key != next_day.run_key


class TestSchedulesAreRegistered:
    def test_all_three_schedules_are_exported(self):
        from schedules import all_schedules

        names = {s.name for s in all_schedules}
        assert {
            "drg_somatik_ingest_schedule",
            "drg_psyk_ingest_schedule",
            "drg_freshness_daily_schedule",
        } <= names


@pytest.mark.parametrize(
    ("publish_created_hours_before_tick", "publish_status", "expected"),
    [
        (None, None, dg.RunRequest),
        (4, dg.DagsterRunStatus.STARTED, dg.SkipReason),
        (4, dg.DagsterRunStatus.SUCCESS, dg.RunRequest),
        (30, dg.DagsterRunStatus.STARTED, dg.RunRequest),
    ],
    ids=[
        "no_publish",
        "publish_from_the_night_running",
        "publish_from_the_night_finished",
        "stale_publish_from_a_dead_worker",
    ],
)
def test_only_a_recent_active_publish_run_holds_the_queue_back(
    publish_created_hours_before_tick, publish_status, expected, monkeypatch, tmp_path
):
    """A queue run during the publish writes arc rows below the checkpoints the
    publish sets when it finishes, and those rows are never read. A run left in
    STARTED by a dead worker must not hold the queue back every day."""
    monkeypatch.setenv("DAGSTER_BRANCH_POSTFIX", "feature-x")
    (tmp_path / "Region_1083_DRG_T26_U_20261123222852.tar.bz2").touch()
    publish_job = "drg_publish_job_feature_x"
    tick = datetime(2026, 11, 24, 7, 0, tzinfo=ZoneInfo("Europe/Copenhagen"))
    publish_runs = (
        []
        if publish_created_hours_before_tick is None
        else [(tick - timedelta(hours=publish_created_hours_before_tick), publish_status)]
    )

    def get_run_records(self, filters, limit=None):
        if filters.job_name != publish_job:
            return []
        return [
            object()
            for created, status in publish_runs
            if (filters.created_after is None or created > filters.created_after)
            and (not filters.statuses or status in filters.statuses)
        ]

    with dg.instance_for_test() as instance:
        monkeypatch.setattr(type(instance), "get_run_records", get_run_records)
        with dg.build_schedule_context(
            instance=instance,
            scheduled_execution_time=tick,
            resources={"drg_share": FileShareResource(base_dir=str(tmp_path))},
        ) as context:
            result = drg_schedules.drg_somatik_ingest_schedule(context)

    assert isinstance(result, expected)


class TestQueueFailureSensor:
    """A failed run stops the cycle: the chain advances on SUCCESS only, so
    every unit queued behind the failure is silently never requested. The
    failing run is red in the UI; the runs that never happened are an absence,
    and that is what this alarm names."""

    def _sensor(self):
        from jobs.drg_jobs import DRG_INGEST_JOBS
        from sensors.drg_queue_sensor import build_drg_queue_failure_sensor

        return build_drg_queue_failure_sensor(ingest_jobs=list(DRG_INGEST_JOBS))

    def test_message_names_the_units_that_will_not_be_processed(self):
        from sensors.drg_queue_sensor import queue_halt_message

        message = queue_halt_message(
            "DRG", "T24/M", [["T25", "M"], ["T26", "M"], ["T26", "U"]], "job", "abc123"
        )
        assert "T25/M" in message and "T26/M" in message and "T26/U" in message
        assert "T24/M" in message

    def test_failure_on_the_last_unit_does_not_claim_units_were_skipped(self):
        from sensors.drg_queue_sensor import queue_halt_message

        message = queue_halt_message("DRG", "T26/U", [], "job", "abc123")
        assert "behandles IKKE" not in message
        assert "SIDSTE" in message
