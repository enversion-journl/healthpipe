# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Schedule for the udredningsret ingest job.

Daily at 04:15 CET although SDS delivers weekly (packaged Monday evening, plus
one monthly file around the 12th): every delivery lands on the share at 03:40
the night after packaging, so 04:15 ingests it the night it arrives. The
extract's delivery detection makes a day without a new file a no-op that reads
nothing (directory listing + one checkpoint lookup), so the cost of checking
daily is negligible, while a delayed weekly cadence would risk the ~3 months
the share keeps. ``ifdb_dfm_daily_schedule`` (23:00) mints dw_ek_Borger for the
stub Patients this ingest creates, the night after the ingest. A real delivery takes
~25 min on healthpipe-dev (extract ~15 min, keys ~6, merge ~2).

The schedule skips while ``udredningsret_publish_job`` is active: the publish sets its
checkpoints when it finishes, so an arc row this ingest writes during the publish would
fall below them and never be read. The skipped delivery is ingested the next day.

Not a dependency of anything downstream yet: staging (US-3+) has its own jobs.
"""

import dagster as dg
from core.active_runs import job_run_active
from core.branch_postfix import get_postfixed_name
from jobs.udredningsret_jobs import udredningsret_ingest_job, udredningsret_publish_job
from schedules.schedule_default_status import get_schedule_default_status


@dg.schedule(
    name="udredningsret_ingest_job_schedule",
    job=udredningsret_ingest_job,
    cron_schedule="15 4 * * *",
    execution_timezone="Europe/Copenhagen",
    default_status=get_schedule_default_status(),
    description=(
        "Check the udredningsret share daily at 04:15 CET and ingest a delivery only when "
        "its packaging timestamp is newer than the DFM delivery checkpoint. A day without "
        "a new file is a no-op that reads nothing. Skips while an udredningsret_publish_job "
        "run is active."
    ),
)
def udredningsret_ingest_daily_schedule(context: dg.ScheduleEvaluationContext):
    if job_run_active(context.instance, get_postfixed_name(udredningsret_publish_job.name)):
        return dg.SkipReason("An udredningsret_publish_job run is still active")
    return dg.RunRequest()


__all__ = ["udredningsret_ingest_daily_schedule"]
