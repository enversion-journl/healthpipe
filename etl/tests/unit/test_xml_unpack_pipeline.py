# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The unpack overlaps parsing with writing and keeps one process pool for the run."""

import threading
from types import SimpleNamespace
from typing import Any

import pytest
from DSI.oracle.ifdb_xml import unpack_runner

pytestmark = pytest.mark.unit


def _batches(*batches: list[dict[str, Any]]):
    pending = list(batches)
    return lambda: pending.pop(0) if pending else []


def test_the_next_batch_is_parsed_while_the_previous_one_is_written():
    second_parsed = threading.Event()
    events: list[str] = []

    def _parse(parents):
        events.append(f"parse {parents[0]['OBJEKT_ID']}")
        if parents[0]["OBJEKT_ID"] == "2":
            second_parsed.set()
        return parents

    def _write(_conn, parents, _parsed):
        if parents[0]["OBJEKT_ID"] == "1":
            assert second_parsed.wait(timeout=5), "batch 2 was not parsed during the write"
        events.append(f"write {parents[0]['OBJEKT_ID']}")

    spec = SimpleNamespace(parse_batch=_parse, write_batch=_write)
    done = unpack_runner._run_batches(
        [object()], spec, _batches([{"OBJEKT_ID": "1"}], [{"OBJEKT_ID": "2"}])
    )

    assert done == (2, 2)
    assert events == ["parse 1", "parse 2", "write 1", "write 2"]


def test_a_failed_write_fails_the_run_after_the_write_in_flight_ends():
    def _write(_conn, parents, _parsed):
        raise RuntimeError(f"write {parents[0]['OBJEKT_ID']} failed")

    spec = SimpleNamespace(parse_batch=lambda parents: parents, write_batch=_write)
    with pytest.raises(RuntimeError, match="write 1 failed"):
        unpack_runner._run_batches(
            [object()], spec, _batches([{"OBJEKT_ID": "1"}], [{"OBJEKT_ID": "2"}])
        )


def _peak_writes_in_flight(write_conns: int) -> int:
    in_flight = [0]
    peak = [0]
    lock = threading.Lock()
    all_writers_busy = threading.Event()

    def _write(_conn, _parents, _parsed):
        with lock:
            in_flight[0] += 1
            peak[0] = max(peak[0], in_flight[0])
            if in_flight[0] == write_conns:
                all_writers_busy.set()
        # Held open until every writer is busy at once, so an overlap is seen if allowed.
        all_writers_busy.wait(timeout=5)
        with lock:
            in_flight[0] -= 1

    spec = SimpleNamespace(parse_batch=lambda parents: parents, write_batch=_write)
    unpack_runner._run_batches(
        [object() for _ in range(write_conns)],
        spec,
        _batches(*([{"OBJEKT_ID": str(i)}] for i in range(6))),
    )
    return peak[0]


def test_writes_in_flight_never_exceed_the_write_connections():
    assert _peak_writes_in_flight(1) == 1
    assert _peak_writes_in_flight(3) == 3


def test_small_batches_and_one_worker_parse_in_process():
    with unpack_runner.ParsePool(abs, workers=4, threshold=100) as pool:
        assert list(pool.map([-1, -2])) == [1, 2]
        assert pool._pool is None
    with unpack_runner.ParsePool(abs, workers=1, threshold=1) as pool:
        assert list(pool.map([-1, -2])) == [1, 2]
        assert pool._pool is None


def test_one_process_pool_serves_every_batch_of_the_run():
    with unpack_runner.ParsePool(abs, workers=2, threshold=1) as pool:
        assert list(pool.map([-1, -2, -3])) == [1, 2, 3]
        first = pool._pool
        assert list(pool.map([-4])) == [4]
        assert pool._pool is first
    assert pool._pool is None


@pytest.mark.parametrize(("configured", "cpus", "expected"), [(6, 32, 6), (0, 32, 31), (0, 1, 1)])
def test_history_parse_workers(monkeypatch, configured, cpus, expected):
    monkeypatch.setattr(unpack_runner, "available_cpus", lambda: cpus)
    assert unpack_runner.history_parse_workers(configured) == expected
