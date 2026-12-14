# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The sensor that keeps the XML history unpack running until it is complete."""

from datetime import datetime, time, timedelta
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import dagster as dg
import pytest
from schedules import ifdb_xml_history_schedules as schedules
from schedules.ifdb_dfm_schedules import DAILY_START_HOUR, TICK_MINUTES
from sensors import ifdb_xml_history_sensor as sensor

pytestmark = pytest.mark.unit

_TZ = ZoneInfo("Europe/Copenhagen")
_NOON = datetime(2026, 11, 25, 12, 0, tzinfo=_TZ)


def _run(job_name: str, **tags: str) -> Any:
    return SimpleNamespace(run_id="r1", job_name=job_name, tags=tags)


class _Instance:
    def __init__(self, runs: list[Any] = (), complete: dict[str, bool] | None = None) -> None:
        self._runs = list(runs)
        self._complete = complete or {}

    def get_runs(self, filters: Any) -> list[Any]:
        return self._runs

    def get_latest_materialization_event(self, key: dg.AssetKey) -> Any:
        name = next(a for a in sensor.HISTORY_ASSETS if key.path[-1].startswith(a))
        if name not in self._complete:
            return None
        value = dg.MetadataValue.bool(self._complete[name])
        return SimpleNamespace(asset_materialization=SimpleNamespace(metadata={"complete": value}))


def test_a_run_is_requested_with_a_config_for_every_history_asset():
    result = sensor.evaluate(_Instance(), _NOON)

    assert isinstance(result, dg.RunRequest)
    assert set(result.run_config["ops"]) == set(sensor.HISTORY_ASSETS)


@pytest.mark.parametrize(
    "run",
    [
        _run("ifdb_xml_history_job_feature_x"),
        _run("ifdb_dfm_daily_job"),
        _run("ifdb_fhir_fuldload_job"),
        _run("__ASSET_JOB", **{"dagster/orchestrator": "ifdb_fhir_fuldload"}),
    ],
)
def test_it_waits_while_other_work_is_active(run):
    assert isinstance(sensor.evaluate(_Instance([run]), _NOON), dg.SkipReason)


@pytest.mark.parametrize(
    ("start_hour", "window"),
    [
        (6, (time(4, 30), time(6, 50))),
        (23, (time(21, 30), time(23, 50))),
        (0, (time(22, 30), time(0, 50))),
    ],
)
def test_the_pause_follows_the_chain_start(start_hour, window):
    assert sensor.pause_window(start_hour, (0, 20, 40)) == window


@pytest.mark.parametrize(
    ("moment", "paused"),
    [
        (time(22, 29), False),
        (time(22, 30), True),
        (time(23, 59), True),
        (time(0, 0), True),
        (time(0, 49), True),
        (time(0, 50), False),
        (time(12, 0), False),
    ],
)
def test_a_pause_that_passes_midnight(moment, paused):
    assert sensor.in_pause(moment, (time(22, 30), time(0, 50))) is paused


@pytest.mark.parametrize(
    ("offset", "waits"),
    [
        (-sensor.PAUSE_LEAD - timedelta(minutes=1), False),
        (-sensor.PAUSE_LEAD, True),
        (timedelta(0), True),
        (timedelta(minutes=TICK_MINUTES[-1]), True),
    ],
)
def test_no_run_starts_around_the_daily_chain(offset, waits):
    first_tick = datetime(2026, 11, 25, DAILY_START_HOUR, TICK_MINUTES[0], tzinfo=_TZ)
    result = sensor.evaluate(_Instance(), first_tick + offset)
    assert isinstance(result, dg.SkipReason) is waits


def test_it_stops_when_both_families_are_complete():
    done = dict.fromkeys(sensor.HISTORY_ASSETS, True)
    assert isinstance(sensor.evaluate(_Instance(complete=done), _NOON), dg.SkipReason)


def test_one_family_still_open_keeps_it_running():
    partly = {sensor.HISTORY_ASSETS[0]: False, sensor.HISTORY_ASSETS[1]: True}
    assert isinstance(sensor.evaluate(_Instance(complete=partly), _NOON), dg.RunRequest)


def test_the_schedule_skips_while_a_history_run_is_active():
    instance = _Instance([_run("ifdb_xml_history_job")])
    assert isinstance(schedules.history_tick(instance), dg.SkipReason)


def test_the_sensor_is_registered_and_stopped_by_default():
    from definitions import defs

    built = defs.get_sensor_def(sensor.SENSOR_NAME)
    assert built.default_status == dg.DefaultSensorStatus.STOPPED
