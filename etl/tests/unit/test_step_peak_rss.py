# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

import json
from types import SimpleNamespace

import pytest
from core import step_peak_rss


@pytest.fixture
def fake_getrusage(monkeypatch):
    def install(platform: str, self_raw: int, children_raw: int) -> None:
        raw_by_who = {
            step_peak_rss.resource.RUSAGE_SELF: self_raw,
            step_peak_rss.resource.RUSAGE_CHILDREN: children_raw,
        }
        monkeypatch.setattr(step_peak_rss.sys, "platform", platform)
        monkeypatch.setattr(
            step_peak_rss.resource,
            "getrusage",
            lambda who: SimpleNamespace(ru_maxrss=raw_by_who[who]),
        )

    return install


@pytest.mark.unit
@pytest.mark.parametrize(
    ("platform", "self_raw", "children_raw"),
    [("linux", 1234 * 1024, 567 * 1024), ("darwin", 1234 * 1024 * 1024, 567 * 1024 * 1024)],
)
def test_peak_rss_message_converts_platform_units_to_mb(
    fake_getrusage, platform, self_raw, children_raw
):
    fake_getrusage(platform, self_raw, children_raw)

    assert json.loads(step_peak_rss.peak_rss_message(1)) == {
        "event": "step_peak_rss",
        "self_mb": 1234,
        "children_mb": 567,
        "in_process": False,
    }


@pytest.mark.unit
def test_peak_rss_message_nulls_self_peak_after_the_first_step_in_a_process(fake_getrusage):
    fake_getrusage("linux", 1234 * 1024, 567 * 1024)

    assert json.loads(step_peak_rss.peak_rss_message(2)) == {
        "event": "step_peak_rss",
        "self_mb": None,
        "children_mb": 567,
        "in_process": True,
    }
