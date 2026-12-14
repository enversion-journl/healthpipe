# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for core.extract.BatchedExtractRows (lazy pickle-sidecar view)."""

from __future__ import annotations

import json
import pickle
from pathlib import Path

import pytest
from core.extract import BatchedExtractRows


def _make_sidecar_dir(
    tmp_path: Path,
    batches: list[list[dict]],
) -> Path:
    """Write a valid sidecar directory with manifest and batch pickle files."""
    sidecar_dir = tmp_path / "sidecars"
    sidecar_dir.mkdir()

    batch_files = []
    row_count = 0
    for idx, batch in enumerate(batches, start=1):
        filename = f"batch-{idx:06d}.pickle"
        batch_files.append(filename)
        with open(sidecar_dir / filename, "wb") as f:
            pickle.dump(batch, f)
        row_count += len(batch)

    manifest = {
        "row_count": row_count,
        "batch_count": len(batches),
        "batch_files": batch_files,
    }
    (sidecar_dir / "manifest.json").write_text(json.dumps(manifest))
    return sidecar_dir


@pytest.mark.unit
class TestBatchedExtractRowsAsList:
    @pytest.mark.parametrize(
        "batches",
        [[[{"id": 1}, {"id": 2}], [{"id": 3}], [{"id": 4}, {"id": 5}]], []],
        ids=["three_batches", "empty"],
    )
    def test_behaves_like_the_concatenated_rows(self, tmp_path, batches):
        flat = [row for batch in batches for row in batch]
        rows = BatchedExtractRows(_make_sidecar_dir(tmp_path, batches))
        assert len(rows) == len(flat)
        assert list(rows) == flat
        assert rows == flat
        assert rows != [*flat, {"id": 99}]


@pytest.mark.unit
class TestBatchedExtractRowsGetItem:
    @pytest.mark.parametrize(
        ("key", "expected"),
        [
            (0, {"i": 0}),
            (1, {"i": 1}),
            (2, {"i": 2}),
            (-1, {"i": 4}),
            (-5, {"i": 0}),
            (slice(1, 4), [{"i": 1}, {"i": 2}, {"i": 3}]),
        ],
    )
    def test_index_and_slice_across_batches(self, tmp_path, key, expected):
        sidecar = _make_sidecar_dir(
            tmp_path, [[{"i": 0}, {"i": 1}], [{"i": 2}], [{"i": 3}, {"i": 4}]]
        )
        assert BatchedExtractRows(sidecar)[key] == expected

    def test_index_out_of_range(self, tmp_path):
        sidecar = _make_sidecar_dir(tmp_path, [[{"v": "a"}]])
        rows = BatchedExtractRows(sidecar)
        with pytest.raises(IndexError):
            rows[5]


@pytest.mark.unit
class TestBatchedExtractRowsIterBatches:
    @pytest.mark.parametrize(
        ("batches", "chunk_size", "expected"),
        [
            ([[{"x": 1}, {"x": 2}], [{"x": 3}]], None, [[{"x": 1}, {"x": 2}], [{"x": 3}]]),
            (
                [[{"x": 1}], [{"x": 2}], [{"x": 3}], [{"x": 4}], [{"x": 5}]],
                2,
                [[{"x": 1}, {"x": 2}], [{"x": 3}, {"x": 4}], [{"x": 5}]],
            ),
            (
                [[{"x": i} for i in range(7)]],
                3,
                [[{"x": 0}, {"x": 1}, {"x": 2}], [{"x": 3}, {"x": 4}, {"x": 5}], [{"x": 6}]],
            ),
            ([[{"x": 1}, {"x": 2}], [{"x": 3}]], 3, [[{"x": 1}, {"x": 2}, {"x": 3}]]),
        ],
        ids=["original_batches", "coalesce", "split", "chunk_equals_total"],
    )
    def test_iter_batches(self, tmp_path, batches, chunk_size, expected):
        rows = BatchedExtractRows(_make_sidecar_dir(tmp_path, batches))
        assert list(rows.iter_batches(chunk_size=chunk_size)) == expected

    def test_chunk_size_zero_raises(self, tmp_path):
        sidecar = _make_sidecar_dir(tmp_path, [[{"x": 1}]])
        rows = BatchedExtractRows(sidecar)
        with pytest.raises(ValueError, match="chunk_size must be >= 1"):
            list(rows.iter_batches(chunk_size=0))
