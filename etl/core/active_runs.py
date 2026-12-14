# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Lookup of Dagster runs of a job, for schedules and sensors that must not overlap it."""

from datetime import UTC, datetime

import dagster as dg

ACTIVE_RUN_STATUSES = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
    dg.DagsterRunStatus.CANCELING,
]


def _in_utc(moment: datetime | None) -> datetime | None:
    """The run storage drops the offset of ``created_after`` and compares with UTC."""
    return moment.astimezone(UTC) if moment is not None else None


def job_run_active(
    instance: dg.DagsterInstance, job_name: str, *, created_after: datetime | None = None
) -> bool:
    """True while a run of the (possibly postfixed) job is queued or running.

    With ``created_after`` (timezone-aware), an active run created earlier does not count.
    """
    return bool(
        instance.get_run_records(
            filters=dg.RunsFilter(
                job_name=job_name,
                statuses=ACTIVE_RUN_STATUSES,
                created_after=_in_utc(created_after),
            ),
            limit=1,
        )
    )


def job_run_created_after(
    instance: dg.DagsterInstance, job_name: str, created_after: datetime
) -> bool:
    """True if a run of the (possibly postfixed) job, in any status, was created after the
    timezone-aware time."""
    return bool(
        instance.get_run_records(
            filters=dg.RunsFilter(job_name=job_name, created_after=_in_utc(created_after)),
            limit=1,
        )
    )


__all__ = ["ACTIVE_RUN_STATUSES", "job_run_active", "job_run_created_after"]
