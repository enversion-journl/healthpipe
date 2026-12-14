# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Sensor tying the DRG publish job to the nightly Borger chain.

``drg_publish_job`` must run AFTER ``ifdb_dfm_daily_job``: the DRG ingest queue
posts stub Patients to Aidbox for unknown CPRs, and those only become a
dw_ek_Borger once that chain has minted them. The cross-job asset edge
(pre_stg_DRGKontakt -> dim_Borger) is not enforced by Dagster at runtime, so a
cron would only move the race — hence a run-status sensor. It listens on
``dwh_borger_keys_job``, which follows that chain and writes dw_sk_Borger on
fct.DRGKontakt, so the two jobs never write the fact at the same time.

It is built once per status a run ends in (SUCCESS, FAILURE and CANCELED), so a
borger-keys run that fails or is cancelled does not hold the publish back: the
fact's writer sets the keys on new rows itself, and the publish job runs the
fact's borger-key asset again before the fact's DSO sync. A run ends in exactly
one of them, so the run_key still yields one publish per borger-keys run.

Not gated on a delivery, unlike ``haiba_publish_sensor``: HAIBA's publish is a
full multi-hour rebuild worth skipping on empty nights, while the DRG publish
is delta all the way down, so a night without a delivery is a cheap no-op.
Firing every night is the point — the nightly run is what re-resolves contacts
left at dw_ek_Borger = -1 (``build_unresolved_borger_scope_sql``), and the fct
MERGE guard plus the 14-day window keep that retry set bounded. The sensor
reads no warehouse table and holds no state.

It skips while an ingest queue is in progress: the publish sets its checkpoints
when it finishes, so an arc row the queue writes during the publish would fall
below them and never be read.
"""

import dagster as dg
from core.branch_postfix import get_postfixed_name
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)
from jobs.drg_jobs import DRG_INGEST_JOBS
from schedules.drg_schedules import KADENCER, queue_in_progress
from schedules.schedule_default_status import get_sensor_default_status

SENSOR_NAME = "drg_publish_sensor"
FAILURE_SENSOR_NAME = "drg_publish_after_failure_sensor"
CANCELED_SENSOR_NAME = "drg_publish_after_cancel_sensor"

_SENSOR_NAMES = {
    dg.DagsterRunStatus.SUCCESS: SENSOR_NAME,
    dg.DagsterRunStatus.FAILURE: FAILURE_SENSOR_NAME,
    dg.DagsterRunStatus.CANCELED: CANCELED_SENSOR_NAME,
}


def build_run_request(publish_job_name: str, parent_run_id: str) -> dg.RunRequest:
    """run_key is per triggering run: a retried tick dedupes, a later night
    publishes again (which is what makes the -1 re-resolution recur)."""
    return dg.RunRequest(
        job_name=publish_job_name,
        run_key=f"drg_publish:{parent_run_id}",
        tags={
            "dagster/triggered_by": SENSOR_NAME,
            "dagster/parent_run_id": parent_run_id,
        },
    )


def evaluate(
    context, *, publish_job_name: str, run_status: dg.DagsterRunStatus
) -> dg.SensorResult | dg.SkipReason:
    """Core sensor logic, kept plain so it unit-tests without the wrapper."""
    sensor_name = _SENSOR_NAMES[run_status]
    job_names = [get_postfixed_name(job.name) for job in DRG_INGEST_JOBS]
    in_progress = [
        leverancetype
        for leverancetype in KADENCER
        if queue_in_progress(context.instance, leverancetype, job_names)
    ]
    if in_progress:
        return dg.SkipReason(
            f"{sensor_name}: the {', '.join(in_progress)} ingest queue is in progress; "
            f"the end of the next {context.dagster_run.job_name} run publishes."
        )
    parent_run_id = context.dagster_run.run_id
    context.log.info(
        f"{sensor_name}: {context.dagster_run.job_name} ended with {run_status.value} — "
        f"requesting {publish_job_name}."
    )
    return dg.SensorResult(run_requests=[build_run_request(publish_job_name, parent_run_id)])


def build_drg_publish_sensor(
    monitored_job: dg.JobDefinition | UnresolvedAssetJobDefinition,
    publish_job: dg.JobDefinition | UnresolvedAssetJobDefinition,
    *,
    run_status: dg.DagsterRunStatus = dg.DagsterRunStatus.SUCCESS,
) -> dg.SensorDefinition:
    """Build the sensor on ``run_status`` (SUCCESS, FAILURE or CANCELED) of ``monitored_job``.
    Must be called after branch-postfixing so it monitors and requests the
    correctly-named jobs."""

    @dg.run_status_sensor(
        run_status=run_status,
        monitored_jobs=[monitored_job],
        request_jobs=[publish_job],
        name=_SENSOR_NAMES[run_status],
        default_status=get_sensor_default_status(),
        description=(
            f"On {monitored_job.name} {run_status.value}: rebuild the DRG DSA layer and "
            f"sync it to DSO, after the chain has minted dw_ek_Borger for the "
            f"ingest queue's stub patients. Not gated on a delivery: the publish is "
            f"delta, so a night without one is a no-op. Skips while a DRG ingest "
            f"queue is in progress."
        ),
    )
    def drg_publish_sensor(context: dg.RunStatusSensorContext):
        return evaluate(context, publish_job_name=publish_job.name, run_status=run_status)

    return drg_publish_sensor


__all__ = [
    "CANCELED_SENSOR_NAME",
    "FAILURE_SENSOR_NAME",
    "SENSOR_NAME",
    "build_drg_publish_sensor",
    "build_run_request",
    "evaluate",
]
