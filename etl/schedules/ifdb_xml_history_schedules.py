# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Nightly schedule for the IFDB XML history unpack."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import dagster as dg
from core.active_runs import ACTIVE_RUN_STATUSES
from DSO.load.sfi_consumers_absent import sfi_consumers_absent_finish_job
from jobs.ifdb_xml_history_jobs import ifdb_xml_history_job
from schedules.ifdb_dfm_schedules import DAILY_START_HOUR, TICK_MINUTES

_FULL_LOAD_JOB_PREFIX = "ifdb_fhir_fuldload_job"
_DAILY_JOB_PREFIX = "ifdb_dfm_daily_job"
_HISTORY_JOB_PREFIX = "ifdb_xml_history_job"
_SFI_STORE_REBUILD_JOB_PREFIX = sfi_consumers_absent_finish_job.name
_FULL_LOAD_ORCHESTRATOR = "ifdb_fhir_fuldload"


def _active_runs(instance: dg.DagsterInstance) -> Sequence[dg.DagsterRun]:
    """Active runs of every code location from the last day: an older one is a dead worker's."""
    return instance.get_runs(
        filters=dg.RunsFilter(
            statuses=ACTIVE_RUN_STATUSES,
            created_after=datetime.now(UTC) - timedelta(hours=24),
        )
    )


def full_load_in_progress(instance: dg.DagsterInstance) -> str | None:
    """Run id of an active full load run in any code location, else None."""
    for run in _active_runs(instance):
        if (
            run.job_name.startswith(_FULL_LOAD_JOB_PREFIX)
            or run.tags.get("dagster/orchestrator") == _FULL_LOAD_ORCHESTRATOR
        ):
            return run.run_id
    return None


def daily_run_in_progress(instance: dg.DagsterInstance) -> str | None:
    """Run id of an active daily chain run, else None."""
    for run in _active_runs(instance):
        if run.job_name.startswith(_DAILY_JOB_PREFIX):
            return run.run_id
    return None


def history_run_in_progress(instance: dg.DagsterInstance) -> str | None:
    """Run id of an active history unpack run, else None."""
    for run in _active_runs(instance):
        if run.job_name.startswith(_HISTORY_JOB_PREFIX):
            return run.run_id
    return None


def sfi_store_rebuild_run_in_progress(instance: dg.DagsterInstance) -> str | None:
    """Run id of an active SFI store rebuild portion, else None."""
    for run in _active_runs(instance):
        if run.job_name.startswith(_SFI_STORE_REBUILD_JOB_PREFIX):
            return run.run_id
    return None


def history_tick(instance: dg.DagsterInstance) -> dg.RunRequest | dg.SkipReason:
    """Tonight's decision: skip while a full load or a history run is active."""
    active = full_load_in_progress(instance)
    if active is not None:
        return dg.SkipReason(f"Full load {active} is running.")
    active = history_run_in_progress(instance)
    if active is not None:
        return dg.SkipReason(f"History run {active} is running.")
    return dg.RunRequest()


@dg.schedule(
    name="ifdb_xml_history_schedule",
    job=ifdb_xml_history_job,
    cron_schedule="0 20 * * *",
    execution_timezone="Europe/Copenhagen",
    # Deliberately not get_schedule_default_status(): which environment unpacks its
    # history, and when, is decided per environment, not by a merge.
    default_status=dg.DefaultScheduleStatus.STOPPED,
    description=(
        "Unpack the next part of the IFDB XML history at 20:00; the daily chain starts at "
        f"{DAILY_START_HOUR}:{TICK_MINUTES[0]:02d}. Each run stops after about max_parents per "
        "asset and resumes at its checkpoint the next night; it is not stopped when the "
        "chain starts. Skips the night while a full load or a history run is running. "
        "Stopped by default; switched on per environment."
    ),
)
def ifdb_xml_history_schedule(context: dg.ScheduleEvaluationContext):
    return history_tick(context.instance)
