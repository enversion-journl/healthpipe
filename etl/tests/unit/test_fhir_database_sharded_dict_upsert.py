# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the sharded parallel write path in
:meth:`FHIRDatabaseResource.batch_upsert_resource_dicts`.

The single-connection fallback semantics live in
``test_fhir_database_batch_upsert_fallback.py``. This file covers the new
parallelism layer:

- worker resolution honours the row/batch/cap bounds
- sharded execution opens one connection per shard and routes the right
  rows to the right shard (correct txid offsets, no overlap)
- worker-thread exceptions propagate
"""

from contextlib import contextmanager
from threading import Lock
from unittest.mock import MagicMock, patch

import pytest
from core.resources import (
    _DB_UPSERT_MAX_WORKERS,
    _DB_UPSERT_MIN_ROWS_PER_WORKER,
    FHIRDatabaseResource,
)

pytestmark = pytest.mark.unit


def _build_resource() -> FHIRDatabaseResource:
    return FHIRDatabaseResource(
        host="localhost",
        port=5432,
        database="aidbox",
        user="postgres",
        password="secret",
    )


def _make_connection_factory(
    *,
    next_txid: int = 100,
    captured_connections: list[MagicMock] | None = None,
):
    """Return a ``get_connection`` patch target that hands out a fresh mock per call.

    The patch target replaces ``FHIRDatabaseResource.get_connection`` with a
    callable that returns a context manager wrapping a brand-new MagicMock
    connection on every invocation. Each connection records its own
    cursor.executemany / cursor.execute / pipeline / commit calls so the
    test can assert on per-shard behaviour.

    A shared lock guards ``next_txid`` so the parallel path's
    ``SELECT MAX(txid)`` returns the same starting value for the test even
    though shard workers race.
    """
    connections = captured_connections if captured_connections is not None else []
    txid_lock = Lock()
    txid_holder = {"value": next_txid}

    def _new_connection() -> MagicMock:
        connection = MagicMock(name="connection")

        cursor = MagicMock(name="cursor")
        cursor_cm = MagicMock(name="cursor_cm")
        cursor_cm.__enter__.return_value = cursor
        cursor_cm.__exit__.return_value = False
        connection.cursor.return_value = cursor_cm

        with txid_lock:
            cursor.fetchone.return_value = [txid_holder["value"]]

        pipeline_cm = MagicMock(name="pipeline_cm")
        pipeline_cm.__enter__.return_value = pipeline_cm
        pipeline_cm.__exit__.return_value = False
        connection.pipeline.return_value = pipeline_cm

        connection._test_cursor = cursor
        connection._test_pipeline = pipeline_cm
        connections.append(connection)
        return connection

    @contextmanager
    def _ctx_factory(self):
        conn = _new_connection()
        try:
            yield conn
        finally:
            pass

    return _ctx_factory, connections


def _sample_dict_resources(n: int) -> list[tuple[str, dict]]:
    return [
        (f"obs-{i}", {"resourceType": "Observation", "id": f"obs-{i}", "status": "final"})
        for i in range(n)
    ]


class TestResolveDictUpsertWorkers:
    @pytest.mark.parametrize(
        ("n_rows", "batch_size", "requested", "expected"),
        [
            (0, 2000, None, 1),
            # Floor division: two shards need at least MIN rows each.
            (_DB_UPSERT_MIN_ROWS_PER_WORKER * 2 - 1, 500, None, 1),
            (_DB_UPSERT_MIN_ROWS_PER_WORKER * 2, 500, None, 2),
            (
                _DB_UPSERT_MIN_ROWS_PER_WORKER * (_DB_UPSERT_MAX_WORKERS + 5),
                2000,
                None,
                _DB_UPSERT_MAX_WORKERS,
            ),
            # One batch only: the n_batches bound dominates.
            (
                _DB_UPSERT_MIN_ROWS_PER_WORKER * _DB_UPSERT_MAX_WORKERS,
                _DB_UPSERT_MIN_ROWS_PER_WORKER * _DB_UPSERT_MAX_WORKERS,
                None,
                1,
            ),
            (_DB_UPSERT_MIN_ROWS_PER_WORKER * _DB_UPSERT_MAX_WORKERS * 4, 2000, 2, 2),
        ],
        ids=["zero_rows", "below_double_min", "double_min", "max_cap", "batch_cap", "requested"],
    )
    def test_resolve_workers(self, n_rows, batch_size, requested, expected) -> None:
        assert (
            FHIRDatabaseResource._resolve_dict_upsert_workers(
                n_rows=n_rows, batch_size=batch_size, requested=requested
            )
            == expected
        )


class TestShardedDictUpsert:
    """End-to-end behaviour of the multi-connection write path."""

    # The production minimum-rows-per-worker bound (5 000) keeps small
    # payloads on the single-connection path. Drop it to 1 in these tests
    # so a few synthetic rows are enough to exercise the sharded code.
    MIN_ROWS_PER_WORKER_OVERRIDE = 1

    def _run_sharded(self, *, rows, workers: int, batch_size: int):
        resource = _build_resource()
        ctx_factory, connections = _make_connection_factory()

        with (
            patch(
                "core.resources._DB_UPSERT_MIN_ROWS_PER_WORKER",
                self.MIN_ROWS_PER_WORKER_OVERRIDE,
            ),
            patch("core.resources.BATCH_UPSERT_FALLBACK_ERROR", RuntimeError),
            patch.object(FHIRDatabaseResource, "get_connection", new=ctx_factory),
            patch("core.resources.dg.get_dagster_logger", return_value=MagicMock()),
        ):
            result = resource.batch_upsert_resource_dicts(
                resource_dicts=rows,
                resource_type="Observation",
                batch_size=batch_size,
                invalidate_cache=False,
                max_workers=workers,
            )
        return result, connections

    def test_each_shard_commits_its_rows_with_contiguous_txids(self) -> None:
        rows = _sample_dict_resources(6)  # 3 shards × 2 rows
        (successes, failures, failed_ids), connections = self._run_sharded(
            rows=rows, workers=3, batch_size=2
        )

        assert successes == 6
        assert failures == 0
        assert failed_ids == []
        # The txid-reservation connection never commits; every shard commits once.
        assert sorted(c.commit.call_count for c in connections) == [0, 1, 1, 1]
        # 100 comes from the mocked SELECT MAX(txid).
        observed_txids = [
            params[1]
            for conn in connections
            for call in conn._test_cursor.executemany.call_args_list
            for params in call.args[1]
        ]
        assert sorted(observed_txids) == [100, 101, 102, 103, 104, 105]

    def test_worker_exception_propagates_to_caller(self) -> None:
        resource = _build_resource()
        ctx_factory, connections = _make_connection_factory()

        # Make every shard connection's executemany raise a *non-database*
        # error (so the fallback path doesn't swallow it). The first
        # connection handed out is the txid-reservation one, so we let
        # that one succeed and make subsequent ones blow up.
        original_factory = ctx_factory

        call_index = {"n": 0}

        @contextmanager
        def _erroring_factory(self):
            with original_factory(self) as conn:
                call_index["n"] += 1
                if call_index["n"] > 1:  # first call is txid lookup
                    conn._test_cursor.executemany.side_effect = ValueError("non-database failure")
                yield conn

        with (
            patch(
                "core.resources._DB_UPSERT_MIN_ROWS_PER_WORKER",
                self.MIN_ROWS_PER_WORKER_OVERRIDE,
            ),
            patch("core.resources.BATCH_UPSERT_FALLBACK_ERROR", RuntimeError),
            patch.object(FHIRDatabaseResource, "get_connection", new=_erroring_factory),
            patch("core.resources.dg.get_dagster_logger", return_value=MagicMock()),
            pytest.raises(ValueError, match="non-database failure"),
        ):
            resource.batch_upsert_resource_dicts(
                resource_dicts=_sample_dict_resources(4),
                resource_type="Observation",
                batch_size=2,
                invalidate_cache=False,
                max_workers=2,
            )
