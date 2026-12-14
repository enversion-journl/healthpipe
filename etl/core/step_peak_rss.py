# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Dagster hooks that log the peak RSS of each step when it ends."""

from __future__ import annotations

import itertools
import json
import resource
import sys
from collections.abc import Iterable

import dagster as dg

_steps_ended_in_process = itertools.count(1)


def max_rss_mb(who: int) -> int:
    """Peak RSS in MB from getrusage; ``ru_maxrss`` is KiB on Linux and bytes on macOS."""
    divisor = 1024 * 1024 if sys.platform == "darwin" else 1024
    return round(resource.getrusage(who).ru_maxrss / divisor)


def peak_rss_message(step_number_in_process: int) -> str:
    """JSON message with the step's own peak and the largest waited-for child's peak in MB."""
    # A second step in one process means in-process execution: the self peak spans steps.
    in_process = step_number_in_process > 1
    entry = {
        "event": "step_peak_rss",
        "self_mb": None if in_process else max_rss_mb(resource.RUSAGE_SELF),
        "children_mb": max_rss_mb(resource.RUSAGE_CHILDREN),
        "in_process": in_process,
    }
    return json.dumps(entry)


def _log_peak_rss(context: dg.HookContext) -> None:
    try:
        context.log.info(peak_rss_message(next(_steps_ended_in_process)))
    except Exception:
        context.log.warning("step peak RSS: could not read peak RSS", exc_info=True)


log_peak_rss_on_success = dg.success_hook(name="log_peak_rss_on_success")(_log_peak_rss)
log_peak_rss_on_failure = dg.failure_hook(name="log_peak_rss_on_failure")(_log_peak_rss)


def with_step_peak_rss_hooks(assets: Iterable) -> list:
    """Attach the peak RSS hooks to every asset definition; pass other objects through."""
    hooks = {log_peak_rss_on_success, log_peak_rss_on_failure}
    return [a.with_hooks(hooks) if isinstance(a, dg.AssetsDefinition) else a for a in assets]
