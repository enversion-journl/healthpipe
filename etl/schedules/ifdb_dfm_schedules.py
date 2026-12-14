# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""IFDB DFM pipeline schedule.

23:00 CET, one hour after ``cpr_ingest_daily_schedule``: both jobs rebuild
``ref_patient_identity``, and this job projects the Patient resources the CPR job
posts. While ``cpr_ingest_job`` is still running, the start moves to the ticks at
23:20 and 23:40; the last one starts the pipeline whether or not the CPR job has
finished. ``organization_daily_schedule`` (21:00) refreshes ``dim.Organisation`` and
the shared CodeSystem tables this job reads. The extraction reads the IFDB cycle that
starts at 17:00.
"""

from datetime import UTC, datetime, timedelta

import dagster as dg
from core.active_runs import job_run_active, job_run_created_after
from core.branch_postfix import get_postfixed_name
from jobs.cpr_jobs import cpr_ingest_job
from jobs.ifdb_dfm_jobs import ifdb_dfm_daily_job
from schedules.schedule_default_status import get_schedule_default_status
from utils.business_time import DW_TIMEZONE

DAILY_START_HOUR = 23
# Minutes past DAILY_START_HOUR. The DQA sensors take the calendar day from the run's
# start, so the last tick leaves the run queue 20 minutes before midnight.
TICK_MINUTES = (0, 20, 40)
_TICK_TIMES = [f"{DAILY_START_HOUR}:{minute:02d}" for minute in TICK_MINUTES]

# Between one and two days: the previous night's run counts, and a dead worker's run
# left in STARTED blocks two nights at most.
ACTIVE_RUN_MAX_AGE = timedelta(hours=36)
_MAX_AGE_HOURS = int(ACTIVE_RUN_MAX_AGE.total_seconds() // 3600)


@dg.schedule(
    name="ifdb_dfm_daily_job_schedule",
    job=ifdb_dfm_daily_job,
    cron_schedule=f"{','.join(str(minute) for minute in TICK_MINUTES)} {DAILY_START_HOUR} * * *",
    execution_timezone="Europe/Copenhagen",
    default_status=get_schedule_default_status(),
    description=(
        f"Trigger the whole IFDB → FHIR pipeline daily at {_TICK_TIMES[0]} CET: "
        "Oracle → ext → arc → FHIR server → SOF → DSO, then the Borger chain "
        "and the SFI_datapoint refresh. One job — no downstream sensor chain. "
        f"Skips while an ifdb_dfm_daily_job run created in the last {_MAX_AGE_HOURS} "
        f"hours is still active. Waits for an active cpr_ingest_job until "
        f"{_TICK_TIMES[-1]} at the latest; the ticks at {' and '.join(_TICK_TIMES[1:])} "
        f"skip when the night's run has already been started."
    ),
)
def ifdb_dfm_daily_schedule(context: dg.ScheduleEvaluationContext):
    tick = (context.scheduled_execution_time or datetime.now(UTC)).astimezone(DW_TIMEZONE)
    job_name = get_postfixed_name(ifdb_dfm_daily_job.name)
    if job_run_active(context.instance, job_name, created_after=tick - ACTIVE_RUN_MAX_AGE):
        return dg.SkipReason("An ifdb_dfm_daily_job run is still active")
    first_tick = tick.replace(minute=TICK_MINUTES[0], second=0, microsecond=0)
    if job_run_created_after(context.instance, job_name, first_tick):
        return dg.SkipReason("The night's ifdb_dfm_daily_job run has already been started")
    if tick.minute != TICK_MINUTES[-1] and job_run_active(
        context.instance, get_postfixed_name(cpr_ingest_job.name)
    ):
        return dg.SkipReason(
            f"A cpr_ingest_job run is still active; a later tick starts the run "
            f"({_TICK_TIMES[-1]} at the latest)"
        )
    return dg.RunRequest()
