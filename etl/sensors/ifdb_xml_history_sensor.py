# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Sensor that keeps the IFDB XML history unpack running until it is complete.

It starts the next bounded run of ``ifdb_xml_history_job`` as soon as the previous one
ends, and stops by itself once both families report their history complete. It starts
no run from 90 minutes before the daily IFDB chain's first tick until 10 minutes after
its last, nor while the daily chain, a full load, an SFI store rebuild portion or another
history run is active. A run already started is not stopped. Stopped by default; switched
on per environment, like the history schedule.
"""

from collections.abc import Sequence
from datetime import datetime, time, timedelta
from typing import Any

import dagster as dg
from core.branch_postfix import get_postfixed_name
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)
from schedules.ifdb_dfm_schedules import DAILY_START_HOUR, TICK_MINUTES
from schedules.ifdb_xml_history_schedules import (
    daily_run_in_progress,
    full_load_in_progress,
    history_run_in_progress,
    sfi_store_rebuild_run_in_progress,
)
from utils.business_time import DW_TIMEZONE

__all__ = ["SENSOR_NAME", "HISTORY_RUN_CONFIG", "build_ifdb_xml_history_sensor", "evaluate"]

SENSOR_NAME = "ifdb_xml_history_sensor"
HISTORY_ASSETS = ("arc_aktivitetsresultat_xml_history_ifdb", "arc_ris_ydelse_xml_history_ifdb")
# Per run and asset: parents, parse processes, writers. About 25 minutes on dev.
HISTORY_RUN_CONFIG: dict[str, Any] = {
    "ops": {
        asset: {"config": {"max_parents": 5_000_000, "parse_workers": 16, "writers": 4}}
        for asset in HISTORY_ASSETS
    }
}
# A run stops on its parent count, not on the clock: the lead is what keeps a run
# started just before the pause clear of the chain.
PAUSE_LEAD = timedelta(minutes=90)
PAUSE_TAIL = timedelta(minutes=10)


def pause_window(start_hour: int, tick_minutes: Sequence[int]) -> tuple[time, time]:
    """Local times between which no run starts, for a chain with these schedule ticks."""
    first_tick = datetime(2000, 1, 2, start_hour, tick_minutes[0])
    last_tick = datetime(2000, 1, 2, start_hour, tick_minutes[-1])
    return (first_tick - PAUSE_LEAD).time(), (last_tick + PAUSE_TAIL).time()


def in_pause(moment: time, window: tuple[time, time]) -> bool:
    """True inside the window, which may pass midnight."""
    pause_from, resume_at = window
    if pause_from <= resume_at:
        return pause_from <= moment < resume_at
    return moment >= pause_from or moment < resume_at


_PAUSE_WINDOW = pause_window(DAILY_START_HOUR, TICK_MINUTES)
_PAUSE_TEXT = f"{_PAUSE_WINDOW[0]:%H:%M}-{_PAUSE_WINDOW[1]:%H:%M}"


def history_complete(instance: Any) -> bool:
    """True when the latest run of every history asset reported its history complete."""
    for asset in HISTORY_ASSETS:
        event = instance.get_latest_materialization_event(dg.AssetKey(get_postfixed_name(asset)))
        materialization = getattr(event, "asset_materialization", None)
        complete = (getattr(materialization, "metadata", None) or {}).get("complete")
        if not getattr(complete, "value", False):
            return False
    return True


def evaluate(instance: Any, now: datetime) -> dg.RunRequest | dg.SkipReason:
    """Core sensor logic, kept plain so it unit-tests without the wrapper."""
    if history_complete(instance):
        return dg.SkipReason(f"{SENSOR_NAME}: the history is complete; switch the sensor off.")
    if in_pause(now.astimezone(DW_TIMEZONE).time(), _PAUSE_WINDOW):
        return dg.SkipReason(f"{SENSOR_NAME}: no run starts {_PAUSE_TEXT}, around the daily chain.")
    for check, what in (
        (history_run_in_progress, "history run"),
        (daily_run_in_progress, "daily run"),
        (full_load_in_progress, "full load"),
        (sfi_store_rebuild_run_in_progress, "SFI store rebuild portion"),
    ):
        active = check(instance)
        if active is not None:
            return dg.SkipReason(f"{SENSOR_NAME}: {what} {active} is active.")
    return dg.RunRequest(run_config=HISTORY_RUN_CONFIG, tags={"dagster/triggered_by": SENSOR_NAME})


def build_ifdb_xml_history_sensor(
    history_job: dg.JobDefinition | UnresolvedAssetJobDefinition,
) -> dg.SensorDefinition:
    """Build the sensor with the (possibly postfixed) history job."""

    @dg.sensor(
        job=history_job,
        name=SENSOR_NAME,
        minimum_interval_seconds=300,
        default_status=dg.DefaultSensorStatus.STOPPED,
        description=(
            f"Starts the next run of {history_job.name} as soon as the previous one ends, "
            f"until the history of both families is complete. Starts no run {_PAUSE_TEXT} "
            f"(the daily chain starts at {DAILY_START_HOUR}:{TICK_MINUTES[0]:02d}) or while a "
            "full load, the daily chain, an SFI store rebuild portion or another history run "
            "is active; a run already started is not stopped. Stopped by default; switched on "
            "per environment."
        ),
    )
    def ifdb_xml_history_sensor(context: dg.SensorEvaluationContext):
        return evaluate(context.instance, datetime.now(DW_TIMEZONE))

    return ifdb_xml_history_sensor
