# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The switch for running the SFI chain without consumers, and the asset that sets it."""

from datetime import date
from types import SimpleNamespace

import pytest
from utils.fhir.sfi_consumers import CONSUMERS_ABSENT_TAG, sfi_consumers_absent

pytestmark = pytest.mark.unit


class _Dfm:
    def __init__(self, since=None):
        self.since = since
        self.set_calls: list[dict] = []

    def get_checkpoint(self, schema, table, *, scope="staging"):
        return (
            self.since
            if (schema, table, scope)
            == (
                "fhir",
                "SFI_datapoint_store",
                "sfi_consumers",
            )
            else None
        )

    def set_checkpoint(self, schema, table, **kwargs):
        self.set_calls.append({"schema": schema, "table": table, **kwargs})
        self.since = kwargs["value"]


def _ctx(tags=None):
    return SimpleNamespace(run=SimpleNamespace(tags=tags or {}), log=SimpleNamespace(info=print))


@pytest.mark.parametrize(
    ("since", "tag", "absent"),
    [
        ("2026-10-27 09:00:00", None, True),
        (None, None, False),
        (None, "true", True),
        ("2026-10-27 09:00:00", "false", False),
    ],
)
def test_the_dfm_row_switches_the_chain_and_a_run_tag_overrides_it(since, tag, absent):
    tags = {CONSUMERS_ABSENT_TAG: tag} if tag else {}
    assert sfi_consumers_absent(_ctx(tags), _Dfm(since)) is absent


def test_start_sets_the_switch_once_and_keeps_its_first_time(monkeypatch):
    import DSO.load.sfi_consumers_absent as start

    dfm = _Dfm()
    monkeypatch.setattr(start, "DfmManager", lambda *a: dfm)
    run = start.sfi_consumers_absent_start.op.compute_fn.decorated_fn

    first = run(_ctx(), None).metadata["consumers_absent_since"].value
    second = run(_ctx(), None).metadata["consumers_absent_since"].value

    assert first == second and len(dfm.set_calls) == 1
    assert dfm.set_calls[0]["scope"] == "sfi_consumers"
    assert sfi_consumers_absent(_ctx(), dfm)


_SWITCH = ("fhir", "SFI_datapoint_store", "sfi_consumers")
_FINISH_MARK = ("fhir", "SFI_datapoint_store", "sfi_consumers_finish")
_MARKER = ("arc", "ifdb_fuldload", "backfill")


@pytest.mark.parametrize(
    ("switch_on", "store_emptied", "history_in", "expected"),
    [
        (True, False, False, []),
        (False, False, True, []),
        (False, True, True, []),
        (True, False, True, ["empty_store", "rebuild_consumer_indexes", "switch_off"]),
        (True, True, True, ["rebuild_consumer_indexes", "switch_off"]),
        (True, True, False, []),
    ],
    ids=[
        "history_not_in",
        "chain_has_consumers",
        "store_rebuilt_in_portions",
        "history_in",
        "store_already_emptied",
        "new_full_load_during_the_rebuild",
    ],
)
def test_release_plan(switch_on, store_emptied, history_in, expected):
    from DSO.load.sfi_consumers_absent import release_plan

    plan = release_plan(switch_on=switch_on, store_emptied=store_emptied, history_in=history_in)
    assert plan == expected


@pytest.mark.parametrize(
    ("marker", "written_on", "expected"),
    [
        ("2026-10-31", date(2026, 11, 5), True),
        ("2026-09-30", date(2026, 10, 15), True),
        ("2026-08-31", date(2026, 10, 1), False),
        ("2026-11-30", None, True),
        (None, None, False),
    ],
    ids=[
        "caught_up_before_the_month_change",
        "caught_up_months_ago",
        "a_window_was_left_when_written",
        "no_write_time_uses_today",
        "no_marker",
    ],
)
def test_the_full_load_stays_caught_up_once_its_marker_was_written_caught_up(
    marker, written_on, expected
):
    from DSO.load.sfi_consumers_absent import history_caught_up

    assert history_caught_up(marker, written_on, date(2026, 12, 9)) is expected


class _FinishDfm:
    """DFM rows by (schema, table, scope)."""

    def __init__(self, *, switch=None, marker=None, finish_mark=None):
        self.rows = {_SWITCH: switch, _FINISH_MARK: finish_mark, _MARKER: marker}

    def get_checkpoint(self, schema, table, *, scope="staging"):
        return self.rows.get((schema, table, scope))

    def checkpoint_updated_at(self, schema, table, *, scope="staging"):
        return None

    def set_checkpoint(self, schema, table, *, value=None, mode="delta", scope="staging"):
        self.rows[(schema, table, scope)] = value or "now"


def _patch(monkeypatch, dfm, done, *, slices_left=0):
    import dagster as dg
    import DSO.load.sfi_consumers_absent as module

    def step(name, result):
        def run(*args, **kwargs):
            done.append(name)
            return result

        return run

    def clear(mssql, scope, reason):
        done.append(f"clear {scope}")
        dfm.rows[("fhir", "SFI_datapoint_store", scope)] = None

    reconciled = dg.MaterializeResult(metadata={"slices_left": dg.MetadataValue.int(slices_left)})
    monkeypatch.setattr(module, "DfmManager", lambda *a: dfm)
    monkeypatch.setattr(module, "empty_sfi_datapoint_store", step("empty", 0))
    monkeypatch.setattr(module, "reconcile_sfi_datapoint_store", step("reconcile", reconciled))
    monkeypatch.setattr(module, "_rebuild_disabled", step("indexes", []))
    monkeypatch.setattr(module, "_clear_row", clear)
    return module


def test_the_release_step_empties_the_store_once_and_turns_the_switch_off(monkeypatch):
    dfm = _FinishDfm(switch="2026-10-27 09:00:00", marker="2099-12-31")
    done: list[str] = []
    module = _patch(monkeypatch, dfm, done)
    end = module.sfi_consumers_absent_end.op.compute_fn.decorated_fn

    end(_ctx(), None, None)
    # Each index rebuild covers DSO and staging.
    assert done == [
        "clear sfi_store_rebuild_done",
        "clear sfi_store_rebuild_start",
        "empty",
        "indexes",
        "indexes",
        "clear sfi_consumers",
    ]
    assert dfm.rows[_SWITCH] is None and dfm.rows[_FINISH_MARK] is not None

    done.clear()
    end(_ctx(), None, None)
    assert done == []


@pytest.mark.parametrize(("slices_left", "rebuilt"), [(2, False), (0, True)])
def test_a_portion_clears_the_rebuild_rows_only_when_the_last_slice_is_in(
    monkeypatch, slices_left, rebuilt
):
    from DSO.load.sfi_consumers_absent import StoreRebuildPortionConfig

    dfm = _FinishDfm(finish_mark="now")
    done: list[str] = []
    module = _patch(monkeypatch, dfm, done, slices_left=slices_left)
    portion = module.sfi_consumers_absent_finish.op.compute_fn.decorated_fn

    portion(_ctx(), StoreRebuildPortionConfig(), None, None, None)
    assert done[0] == "reconcile"
    assert (dfm.rows[_FINISH_MARK] is None) is rebuilt


@pytest.mark.parametrize(
    ("switch", "finish_mark"),
    [("2026-10-27 09:00:00", "now"), (None, None)],
    ids=["release_step_not_run", "store_not_being_rebuilt"],
)
def test_a_portion_does_nothing_unless_the_release_step_has_emptied_the_store(
    monkeypatch, switch, finish_mark
):
    from DSO.load.sfi_consumers_absent import StoreRebuildPortionConfig

    dfm = _FinishDfm(switch=switch, finish_mark=finish_mark)
    done: list[str] = []
    module = _patch(monkeypatch, dfm, done)
    portion = module.sfi_consumers_absent_finish.op.compute_fn.decorated_fn

    portion(_ctx(), StoreRebuildPortionConfig(), None, None, None)
    assert done == []
