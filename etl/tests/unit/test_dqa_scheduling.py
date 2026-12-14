# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Contract tests for DQA automation: the post-ETL sensors (AND-join + daily/weekly
split), the staggered Saturday DSO crons, and the auto-enable status helper.

Pure/mock -- no DB, no Dagster run.
"""

from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest
from dqa import dso_jobs
from dqa.jobs import dqa_jobs
from dqa.schedules import build_dso_weekly_schedules
from dqa.sensors import (
    DQA_AFTER_ETL_SENSOR_SPECS,
    DQA_ARC_REMEDIATION_SENSOR_SPECS,
    _evaluate,
    _evaluate_arc_remediation,
)
from utils.business_time import DW_TIMEZONE

pytestmark = pytest.mark.unit

# 2022-01-01 was a Saturday; 2022-01-04 a Tuesday.
_SAT = datetime(2022, 1, 1, 8, 0, tzinfo=DW_TIMEZONE).timestamp()
_TUE = datetime(2022, 1, 4, 8, 0, tzinfo=DW_TIMEZONE).timestamp()

_REAL_DQA_JOBS = {j.name for j in dqa_jobs} | {j.name for j in dso_jobs}


def _ctx(start_epoch, succeeded_jobs):
    """Mock RunStatusSensorContext whose monitored run started at start_epoch and
    where every job in ``succeeded_jobs`` has a same-day SUCCESS run."""
    inst = MagicMock()
    inst.get_run_record_by_id.return_value = SimpleNamespace(start_time=start_epoch)

    def _records(filters=None, limit=50):
        return (
            [SimpleNamespace(start_time=start_epoch)] if filters.job_name in succeeded_jobs else []
        )

    inst.get_run_records.side_effect = _records
    return SimpleNamespace(
        dagster_run=SimpleNamespace(run_id="run-1"), instance=inst, log=MagicMock()
    )


# --- spec integrity --------------------------------------------------------------


def test_specs_reference_real_jobs():
    """definitions.py skips a spec whose jobs are missing, so a renamed job silently
    drops its DQA sensor."""
    from jobs import all_jobs

    etl_jobs = {j.name for j in all_jobs}
    assert DQA_AFTER_ETL_SENSOR_SPECS, "no sensor specs found"
    for spec in DQA_AFTER_ETL_SENSOR_SPECS:
        for jn in spec["monitored"]:
            assert jn in etl_jobs, f"{spec['name']} monitors {jn}, which is not a defined job"
        requested = ([spec["daily_job"]] if spec["daily_job"] else []) + spec["weekly_jobs"]
        for jn in requested:
            assert jn in _REAL_DQA_JOBS, f"{jn} is not a real DQA/DSO job"


# --- _evaluate: AND-join + daily/weekly gating -----------------------------------

# The deployed FHIR spec monitors one job today, but the AND-join must keep
# working for any spec that lists several — so exercise it with a pair.
_FHIR_ARGS = dict(
    name="dqa_fhir_after_etl",
    monitored_names=["ifdb_dfm_daily_job", "erp_daily_dfm_job"],
    daily_name="dqa_fhir_daily_job",
    weekly_names=["dqa_fhir_weekly_job", "dqa_dso_fhir_job"],
)


def test_evaluate_skips_until_both_monitored_jobs_succeed():
    # Only one of the two downstream jobs has succeeded today -> wait.
    ctx = _ctx(_SAT, {"ifdb_dfm_daily_job"})
    result = _evaluate(ctx, **_FHIR_ARGS)
    assert isinstance(result, dg.SkipReason)


def test_evaluate_saturday_requests_daily_and_weekly():
    ctx = _ctx(_SAT, {"ifdb_dfm_daily_job", "erp_daily_dfm_job"})
    result = _evaluate(ctx, **_FHIR_ARGS)
    assert isinstance(result, list)
    jobs = {r.job_name for r in result}
    assert jobs == {"dqa_fhir_daily_job", "dqa_fhir_weekly_job", "dqa_dso_fhir_job"}
    # run_keys are day-scoped so the two success events collapse to one run each.
    assert all("2022-01-01" in r.run_key for r in result)


def test_evaluate_weekday_requests_daily_only():
    ctx = _ctx(_TUE, {"ifdb_dfm_daily_job", "erp_daily_dfm_job"})
    result = _evaluate(ctx, **_FHIR_ARGS)
    assert isinstance(result, list)
    assert {r.job_name for r in result} == {"dqa_fhir_daily_job"}


def test_evaluate_arc_style_weekly_only_skips_on_weekday():
    # daily_name=None (arc has no daily); Saturday -> request weekly, weekday -> skip.
    arc = dict(
        name="dqa_arc_ifdb_after_archive",
        monitored_names=["ifdb_dfm_daily_job"],
        daily_name=None,
        weekly_names=["dqa_arc_ifdb_weekly_job"],
    )
    sat = _evaluate(_ctx(_SAT, {"ifdb_dfm_daily_job"}), **arc)
    assert isinstance(sat, list) and {r.job_name for r in sat} == {"dqa_arc_ifdb_weekly_job"}

    tue = _evaluate(_ctx(_TUE, {"ifdb_dfm_daily_job"}), **arc)
    assert isinstance(tue, dg.SkipReason)


# --- arc remediation after the weekly check --------------------------------------


@pytest.mark.parametrize(
    "started_by_sensor, re_executed",
    [(True, False), (False, False), (True, True)],
    ids=["sensor", "manual", "re-executed"],
)
def test_arc_remediation_sensor_requests_every_entity_once_after_a_sensor_started_check(
    started_by_sensor, re_executed
):
    """A manual or re-executed check run triggers nothing; the sensor's gets one run per entity."""
    from dqa.remediation.arc_remediation import dqa_arc_remediation, dqa_arc_remediation_job

    job = dg.Definitions(
        assets=[dqa_arc_remediation],
        jobs=[dqa_arc_remediation_job],
        resources={
            key: dg.ResourceDefinition.none_resource()
            for key in dqa_arc_remediation.required_resource_keys - {"io_manager"}
        },
    ).get_job_def(dqa_arc_remediation_job.name)
    assert DQA_ARC_REMEDIATION_SENSOR_SPECS, "no auto_remediation source -- spec builder is broken"
    for spec in DQA_ARC_REMEDIATION_SENSOR_SPECS:
        ctx = _ctx(_SAT, set())
        ctx.dagster_run.tags = (
            {"dagster/triggered_by": spec["trigger"], "dagster/parent_run_id": "archive-run"}
            if started_by_sensor
            else {}
        )
        if re_executed:
            # What Dagster's re-execution adds on top of the parent run's tags.
            ctx.dagster_run.tags |= {
                "dagster/parent_run_id": "failed-check-run",
                "dagster/root_run_id": "failed-check-run",
            }
        result = _evaluate_arc_remediation(
            ctx, name=spec["name"], trigger=spec["trigger"], entities=spec["entities"]
        )
        if not started_by_sensor or re_executed:
            assert isinstance(result, dg.SkipReason)
            continue
        assert spec["entities"] and len({r.run_key for r in result}) == len(spec["entities"])
        requested = [
            dg.validate_run_config(job, r.run_config)["ops"]["dqa_arc_remediation"]["config"]
            for r in result
        ]
        assert sorted(c["entity"] for c in requested) == sorted(spec["entities"])
        assert not any(c["dry_run"] for c in requested)


# --- DSO weekly staggered crons --------------------------------------------------


def test_dso_weekly_schedules_run_on_saturday_staggered():
    scheds = build_dso_weekly_schedules(dso_jobs)
    assert scheds, "no DSO weekly schedules built"
    minutes = []
    for s in scheds:
        m, h, _, _, dow = s.cron_schedule.split()
        assert dow == "6"  # Saturday
        minutes.append(int(h) * 60 + int(m))
    minutes.sort()
    assert all(minutes[i + 1] - minutes[i] >= 30 for i in range(len(minutes) - 1))


def test_hvert_dso_domaene_undtagen_fhir_har_en_cron():
    """Et nyt domaene i ALL_SYNC_CONFIGS faar sit dqa_dso_<domaene>_job af dqa/dso.py, men
    build_dso_weekly_schedules springer det tavst over uden en post i
    _DSO_WEEKLY_CRONS (``if cron is None: continue``) — og saa afstemmes DSO-kopien
    aldrig af sig selv. Denne test udleder forventningen fra de faktiske jobs, saa
    naeste domaene fejler her i stedet for at blive glemt. Skal et job bevidst
    parkeres, er stedet _ALWAYS_STOPPED_DOMAINS (som ERP), ikke en manglende cron."""
    from dqa.schedules import _dso_domain

    domaener = {_dso_domain(j.name) for j in dso_jobs} - {None, "fhir"}
    planlagte = {
        s.name[len("dqa_dso_") : -len("_job_schedule")]
        for s in build_dso_weekly_schedules(dso_jobs)
    }
    assert domaener == planlagte, f"uden cron: {sorted(domaener - planlagte)}"


# --- auto-enable status ----------------------------------------------------------


def test_get_sensor_default_status_follows_auto_enable():
    from schedules import schedule_default_status as sds

    with patch.object(sds, "should_auto_enable_schedules", return_value=True):
        assert sds.get_sensor_default_status() == dg.DefaultSensorStatus.RUNNING
    with patch.object(sds, "should_auto_enable_schedules", return_value=False):
        assert sds.get_sensor_default_status() == dg.DefaultSensorStatus.STOPPED
