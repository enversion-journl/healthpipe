# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Sensor that keeps the SFI store rebuild running, one bounded portion after the other.

It starts the next portion of ``sfi_consumers_absent_finish_job`` as soon as the previous one
ends, and starts nothing once the store is rebuilt. Like the XML history sensor it starts no
run from 90 minutes before the daily IFDB chain's first tick until 10 minutes after its last,
nor while the daily chain, a full load, an XML history run or another portion is active. A
portion already started is not stopped. After a failed portion it starts nothing until a portion
started by hand succeeds. The sensor is stopped by default in every environment.
"""

from datetime import datetime
from typing import Any

import dagster as dg
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource, mssql_python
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
from sensors.ifdb_xml_history_sensor import in_pause, pause_window
from utils.business_time import DW_TIMEZONE
from utils.fhir.sfi_consumers import sfi_consumers_absent, sfi_store_rebuild_pending

__all__ = ["SENSOR_NAME", "build_sfi_consumers_absent_finish_sensor", "evaluate"]

SENSOR_NAME = "sfi_consumers_absent_finish_sensor"

TRANSIENT_ERRORS: tuple[type[BaseException], ...] = (
    (mssql_python.Error,) if mssql_python is not None else ()
)

_PAUSE_WINDOW = pause_window(DAILY_START_HOUR, TICK_MINUTES)
_PAUSE_TEXT = f"{_PAUSE_WINDOW[0]:%H:%M}-{_PAUSE_WINDOW[1]:%H:%M}"


def evaluate(
    instance: Any, now: datetime, mssql: MSSQLResource, context: Any = None, *, job_name: str
) -> dg.RunRequest | dg.SkipReason:
    """Core sensor logic, kept plain so it unit-tests without the wrapper."""
    if in_pause(now.astimezone(DW_TIMEZONE).time(), _PAUSE_WINDOW):
        return dg.SkipReason(f"{SENSOR_NAME}: no run starts {_PAUSE_TEXT}, around the daily chain.")
    for check, what in (
        (sfi_store_rebuild_run_in_progress, "store rebuild portion"),
        (daily_run_in_progress, "daily run"),
        (full_load_in_progress, "full load"),
        (history_run_in_progress, "XML history run"),
    ):
        active = check(instance)
        if active is not None:
            return dg.SkipReason(f"{SENSOR_NAME}: {what} {active} is active.")
    last = next(iter(instance.get_runs(filters=dg.RunsFilter(job_name=job_name), limit=1)), None)
    if last is not None and last.status == dg.DagsterRunStatus.FAILURE:
        return dg.SkipReason(
            f"{SENSOR_NAME}: the last portion {last.run_id} failed; start {job_name} by hand "
            "once the cause is fixed."
        )
    try:
        dfm = DfmManager(mssql, context)
        pending = sfi_store_rebuild_pending(dfm)
        switch_on = pending and sfi_consumers_absent(dfm=dfm)
    except TRANSIENT_ERRORS as exc:
        return dg.SkipReason(
            f"{SENSOR_NAME}: the rebuild state could not be read ({type(exc).__name__}); "
            "retrying at the next tick."
        )
    if not pending:
        return dg.SkipReason(f"{SENSOR_NAME}: the SFI store is not being rebuilt.")
    if switch_on:
        return dg.SkipReason(
            f"{SENSOR_NAME}: the release step has not ended running without consumers yet."
        )
    return dg.RunRequest(tags={"dagster/triggered_by": SENSOR_NAME})


def build_sfi_consumers_absent_finish_sensor(
    finish_job: dg.JobDefinition | UnresolvedAssetJobDefinition,
) -> dg.SensorDefinition:
    """Build the sensor with the (possibly postfixed) finish job."""

    @dg.sensor(
        job=finish_job,
        name=SENSOR_NAME,
        minimum_interval_seconds=300,
        default_status=dg.DefaultSensorStatus.STOPPED,
        description=(
            f"Starts the next portion of {finish_job.name} as soon as the previous one ends, "
            f"while the SFI store is being rebuilt. Starts no run {_PAUSE_TEXT} (the daily "
            f"chain starts at {DAILY_START_HOUR}:{TICK_MINUTES[0]:02d}) or while the daily "
            "chain, a full load, an XML history run or another portion is active; a portion "
            "already started is not stopped. Starts nothing after a failed portion until one "
            "started by hand succeeds. Stopped by default."
        ),
    )
    def sfi_consumers_absent_finish_sensor(
        context: dg.SensorEvaluationContext, mssql_target_staging: MSSQLResource
    ):
        return evaluate(
            context.instance,
            datetime.now(DW_TIMEZONE),
            mssql_target_staging,
            context,
            job_name=finish_job.name,
        )

    return sfi_consumers_absent_finish_sensor
