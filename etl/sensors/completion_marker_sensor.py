# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Sensor that records in meta.CompletionMarker when the nightly job last succeeded.

The datamart code location runs in another Dagster instance, so it cannot watch
our runs. It polls this row over a linked server instead and starts one load per
new ``dagster_run_id``; ``completed_at_utc`` and ``job_name`` say when that run
ended and which job it was.

``marker_name`` is the contract with the reader. The job that sets it can be
replaced without the reader noticing. A failed run writes nothing, so the reader
waits for the next success.

The reader builds on ``dim.Dato``, whose relative columns ``dim_dato_daily_job``
refreshes at midnight. The marker therefore waits until that job has succeeded
for the day the reader serves: the day after, for a run that ends in the evening.

A plain sensor rather than a run-status sensor: a run-status sensor advances its
cursor past a run even when the evaluation raises, so one failed write would
lose that night's marker. Here the cursor holds the run id last written and only
moves after the write commits, so a failed write is retried on the next tick.
"""

from datetime import UTC, date, datetime, timedelta

import dagster as dg
from core.resources import MSSQLResource
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)
from schedules.schedule_default_status import get_sensor_default_status
from utils.business_time import DW_TIMEZONE

SENSOR_NAME = "completion_marker_sensor"
MARKER_TABLE = "[meta].[CompletionMarker]"

# Read by the datamart code location. Renaming it breaks that reader.
BASISMODEL_DAILY_MARKER = "basismodel_daily"

UPSERT_MARKER_SQL = f"""
MERGE {MARKER_TABLE} WITH (HOLDLOCK) AS target
USING (
    SELECT ? AS marker_name, ? AS completed_at_utc, ? AS job_name, ? AS dagster_run_id
) AS source
    ON target.[marker_name] = source.marker_name
WHEN MATCHED THEN UPDATE SET
    [completed_at_utc] = source.completed_at_utc,
    [job_name] = source.job_name,
    [dagster_run_id] = source.dagster_run_id
WHEN NOT MATCHED THEN
    INSERT ([marker_name], [completed_at_utc], [job_name], [dagster_run_id])
    VALUES (source.marker_name, source.completed_at_utc, source.job_name, source.dagster_run_id);
"""


def write_marker(
    mssql: MSSQLResource,
    marker_name: str,
    completed_at_utc: datetime,
    job_name: str,
    run_id: str,
) -> None:
    """Point the marker at this run."""
    with mssql.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(UPSERT_MARKER_SQL, (marker_name, completed_at_utc, job_name, run_id))
            conn.commit()
        finally:
            cursor.close()


def run_end_utc(record) -> datetime:
    """The run's end time as a naive UTC datetime, the form DATETIME2 stores."""
    return datetime.fromtimestamp(record.end_time, UTC).replace(tzinfo=None)


def dato_refresh_date(end_time: float, night_start_hour: int) -> date:
    """The Europe/Copenhagen date dim.Dato must be refreshed for: the next day when
    the run ended at or after ``night_start_hour``, else the day it ended."""
    ended = datetime.fromtimestamp(end_time, DW_TIMEZONE)
    if ended.hour >= night_start_hour:
        return ended.date() + timedelta(days=1)
    return ended.date()


def dato_refreshed_for(instance: dg.DagsterInstance, dato_job_name: str, day: date) -> bool:
    """True if the latest successful run of ``dato_job_name`` started on ``day`` or later."""
    records = instance.get_run_records(
        filters=dg.RunsFilter(job_name=dato_job_name, statuses=[dg.DagsterRunStatus.SUCCESS]),
        limit=1,
    )
    if not records or not records[0].start_time:
        return False
    return datetime.fromtimestamp(records[0].start_time, DW_TIMEZONE).date() >= day


def evaluate(
    context,
    *,
    job_name: str,
    marker_name: str,
    dato_job_name: str,
    night_start_hour: int,
    mssql: MSSQLResource,
):
    """Write the marker for the latest successful run of ``job_name`` once, after
    ``dato_job_name`` has refreshed dim.Dato for the day the reader serves."""
    records = context.instance.get_run_records(
        filters=dg.RunsFilter(job_name=job_name, statuses=[dg.DagsterRunStatus.SUCCESS]),
        limit=1,
        order_by="end_time",
    )
    if not records:
        return dg.SkipReason(f"{SENSOR_NAME}: {job_name} has no successful run yet.")

    record = records[0]
    run_id = record.dagster_run.run_id
    if run_id == context.cursor:
        return dg.SkipReason(
            f"{SENSOR_NAME}: marker '{marker_name}' already points at {job_name} run {run_id}."
        )

    refresh_date = dato_refresh_date(record.end_time, night_start_hour)
    if not dato_refreshed_for(context.instance, dato_job_name, refresh_date):
        return dg.SkipReason(
            f"{SENSOR_NAME}: {job_name} run {run_id} waits for {dato_job_name} to "
            f"refresh dim.Dato for {refresh_date}."
        )

    write_marker(mssql, marker_name, run_end_utc(record), job_name, run_id)
    context.update_cursor(run_id)
    context.log.info(f"{SENSOR_NAME}: marker '{marker_name}' set for {job_name} run {run_id}.")
    return dg.SkipReason(f"{SENSOR_NAME}: marker '{marker_name}' set for run {run_id}.")


def build_completion_marker_sensor(
    monitored_job: dg.JobDefinition | UnresolvedAssetJobDefinition,
    marker_name: str,
    dato_job: dg.JobDefinition | UnresolvedAssetJobDefinition,
    night_start_hour: int,
) -> dg.SensorDefinition:
    """Build the sensor against the postfixed jobs, so it reads the deployed jobs' runs.

    A monitored run that ends at or after ``night_start_hour`` (Europe/Copenhagen)
    waits for the next day's ``dato_job`` run.
    """

    @dg.sensor(
        name=SENSOR_NAME,
        minimum_interval_seconds=60,
        default_status=get_sensor_default_status(),
        description=(
            f"After each {monitored_job.name} SUCCESS: set marker '{marker_name}' in "
            f"{MARKER_TABLE} on staging, which the datamart code location polls "
            f"to start its own load. Waits until {dato_job.name} has refreshed dim.Dato: "
            f"for the next day when the run ended at {night_start_hour}:00 or later."
        ),
    )
    def completion_marker_sensor(
        context: dg.SensorEvaluationContext,
        mssql_target_staging: MSSQLResource,
    ):
        return evaluate(
            context,
            job_name=monitored_job.name,
            marker_name=marker_name,
            dato_job_name=dato_job.name,
            night_start_hour=night_start_hour,
            mssql=mssql_target_staging,
        )

    return completion_marker_sensor


__all__ = [
    "BASISMODEL_DAILY_MARKER",
    "MARKER_TABLE",
    "SENSOR_NAME",
    "build_completion_marker_sensor",
    "dato_refresh_date",
    "dato_refreshed_for",
    "evaluate",
    "write_marker",
]
