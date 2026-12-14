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

A plain sensor rather than a run-status sensor: a run-status sensor advances its
cursor past a run even when the evaluation raises, so one failed write would
lose that night's marker. Here the cursor holds the run id last written and only
moves after the write commits, so a failed write is retried on the next tick.
"""

from datetime import UTC, datetime

import dagster as dg
from core.resources import MSSQLResource
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)
from schedules.schedule_default_status import get_sensor_default_status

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


def evaluate(context, *, job_name: str, marker_name: str, mssql: MSSQLResource):
    """Write the marker for the latest successful run of ``job_name`` once."""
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

    write_marker(mssql, marker_name, run_end_utc(record), job_name, run_id)
    context.update_cursor(run_id)
    context.log.info(f"{SENSOR_NAME}: marker '{marker_name}' set for {job_name} run {run_id}.")
    return dg.SkipReason(f"{SENSOR_NAME}: marker '{marker_name}' set for run {run_id}.")


def build_completion_marker_sensor(
    monitored_job: dg.JobDefinition | UnresolvedAssetJobDefinition,
    marker_name: str,
) -> dg.SensorDefinition:
    """Build the sensor against the postfixed job, so it reads the deployed job's runs."""

    @dg.sensor(
        name=SENSOR_NAME,
        minimum_interval_seconds=60,
        default_status=get_sensor_default_status(),
        description=(
            f"After each {monitored_job.name} SUCCESS: set marker '{marker_name}' in "
            f"{MARKER_TABLE} on staging, which the datamart code location polls "
            f"to start its own load."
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
            mssql=mssql_target_staging,
        )

    return completion_marker_sensor


__all__ = [
    "BASISMODEL_DAILY_MARKER",
    "MARKER_TABLE",
    "SENSOR_NAME",
    "build_completion_marker_sensor",
    "evaluate",
    "write_marker",
]
