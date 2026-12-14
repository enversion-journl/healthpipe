# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Sensor starting ``dwh_borger_keys_job`` once the nightly Borger chain has succeeded.

``ifdb_dfm_daily_job`` rebuilds dim.Borger. The DWH tables' dw_sk_Borger must follow a new
borger version also on nights the source does not publish, so the job runs after every
successful chain. ``drg_publish_sensor`` and ``udredningsret_publish_sensor`` listen on this
job's end in turn, so a publish and this job never write the same table at once.
"""

import dagster as dg
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)
from schedules.schedule_default_status import get_sensor_default_status

SENSOR_NAME = "dwh_borger_keys_sensor"


def build_run_request(job_name: str, parent_run_id: str) -> dg.RunRequest:
    """run_key is per triggering run, so a retried tick does not start the job twice."""
    return dg.RunRequest(
        job_name=job_name,
        run_key=f"dwh_borger_keys:{parent_run_id}",
        tags={
            "dagster/triggered_by": SENSOR_NAME,
            "dagster/parent_run_id": parent_run_id,
        },
    )


def build_dwh_borger_keys_sensor(
    borger_chain_job: dg.JobDefinition | UnresolvedAssetJobDefinition,
    borger_keys_job: dg.JobDefinition | UnresolvedAssetJobDefinition,
) -> dg.SensorDefinition:
    """Build the sensor with concrete job references. Must be called after
    branch-postfixing so it monitors and requests the correctly-named jobs."""

    @dg.run_status_sensor(
        run_status=dg.DagsterRunStatus.SUCCESS,
        monitored_jobs=[borger_chain_job],
        request_jobs=[borger_keys_job],
        name=SENSOR_NAME,
        default_status=get_sensor_default_status(),
        description=(
            f"On {borger_chain_job.name} SUCCESS: set dw_sk_Borger and populationsansvar on "
            f"the DWH tables from the rebuilt dim.Borger and sync the changed rows to DSO."
        ),
    )
    def dwh_borger_keys_sensor(context: dg.RunStatusSensorContext):
        return dg.SensorResult(
            run_requests=[build_run_request(borger_keys_job.name, context.dagster_run.run_id)]
        )

    return dwh_borger_keys_sensor


__all__ = ["SENSOR_NAME", "build_dwh_borger_keys_sensor", "build_run_request"]
