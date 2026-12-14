# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The udredningsret ingest schedule must not start beside an active publish run."""

from unittest.mock import MagicMock

import dagster as dg
import pytest
from schedules.udredningsret_schedules import udredningsret_ingest_daily_schedule

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("active", [True, False])
def test_schedule_skips_only_while_the_publish_job_is_active(active, monkeypatch):
    monkeypatch.setenv("DAGSTER_BRANCH_POSTFIX", "feature-x")
    records = MagicMock(return_value=[object()] if active else [])
    with dg.instance_for_test() as instance:
        monkeypatch.setattr(type(instance), "get_run_records", records)
        with dg.build_schedule_context(instance=instance) as context:
            result = udredningsret_ingest_daily_schedule(context)
    assert isinstance(result, dg.SkipReason if active else dg.RunRequest)
    assert records.call_args.kwargs["filters"].job_name == "udredningsret_publish_job_feature_x"
