# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""A FHIR builder must never move its checkpoint past rows it has not read.

Builders read arc on ``dw_timestamp_update > checkpoint``. They used to set the
checkpoint to SYSDATETIME() *after* posting, so any archive row written while a
builder ran fell behind the checkpoint and was never read. With the backfill
posting in its own window, that overlap with the daily chain became likely.
"""

from __future__ import annotations

import pathlib
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from core.dfm_manager import DfmManager
from DSA.FHIR.utils.fhir_checkpoint import advance_fhir_checkpoint

_FHIR_DIR = pathlib.Path(__file__).resolve().parents[2] / "DSA" / "FHIR"
_FINISH_TIME_QUERIES = (
    "SELECT CONVERT(NVARCHAR(50), SYSDATETIME(), 121)",
    "SELECT CONVERT(NVARCHAR(50), SYSUTCDATETIME(), 121)",
)

# Captures taken BEFORE reading are fine; these are the known ones.
_ALLOWED_BEFORE_READ = {
    # Captures the window's upper bound before reading.
    "Organization/Organization_SOR_dfm.py",
    # Seeds the child watermark the first time only; not a post-read advance.
    "Encounter/Encounter_IFDB_dfm.py",
}


def _config(advance: bool = True, mode: str = "delta") -> SimpleNamespace:
    return SimpleNamespace(should_advance_checkpoint=advance, mode=mode)


class TestAdvanceFhirCheckpoint:
    def test_moves_to_the_safe_read_start(self) -> None:
        dfm = MagicMock()
        dfm.safe_reader_checkpoint.return_value = "2026-09-29 05:59:00.000"
        run_ctx = SimpleNamespace(started_at="2026-09-29 06:00:00")

        value = advance_fhir_checkpoint(dfm, run_ctx, "Patient", _config(), total_fetched=3)

        dfm.safe_reader_checkpoint.assert_called_once_with("2026-09-29 06:00:00")
        dfm.set_checkpoint.assert_called_once_with(
            "fhir_server", "Patient", value="2026-09-29 05:59:00.000", mode="delta"
        )
        assert value == "2026-09-29 05:59:00.000"

    def test_nothing_fetched_leaves_the_checkpoint(self) -> None:
        dfm = MagicMock()
        assert advance_fhir_checkpoint(dfm, SimpleNamespace(), "Patient", _config(), 0) is None
        dfm.set_checkpoint.assert_not_called()

    def test_a_run_that_may_not_advance_leaves_the_checkpoint(self) -> None:
        dfm = MagicMock()
        cfg = _config(advance=False, mode="period")
        assert advance_fhir_checkpoint(dfm, SimpleNamespace(), "Patient", cfg, 5) is None
        dfm.set_checkpoint.assert_not_called()

    @pytest.mark.parametrize(
        ("hold_back_to", "expected"),
        [
            ("2026-11-11 19:56:38.000000", "2026-11-11 19:56:38.000000"),
            ("2026-11-12 23:00:00.000000", "2026-11-11 21:17:00.0000000"),
            (None, "2026-11-11 21:17:00.0000000"),
        ],
    )
    def test_hold_back_keeps_the_lower_checkpoint(self, hold_back_to, expected) -> None:
        dfm = MagicMock()
        dfm.safe_reader_checkpoint.return_value = "2026-11-11 21:17:00.0000000"
        advance_fhir_checkpoint(
            dfm, SimpleNamespace(started_at="x"), "R", _config(), 10, hold_back_to=hold_back_to
        )
        dfm.set_checkpoint.assert_called_once_with("fhir_server", "R", value=expected, mode="delta")


class TestSafeReaderCheckpoint:
    def _manager_capturing_sql(self) -> tuple[DfmManager, list]:
        seen: list = []
        cursor = MagicMock()
        cursor.execute.side_effect = lambda sql, params=None: seen.append((sql, params))
        cursor.fetchone.return_value = ("2026-09-29 05:00:00.000",)
        conn = MagicMock()
        conn.cursor.return_value = cursor
        manager = DfmManager.__new__(DfmManager)
        manager._get_conn = MagicMock()
        manager._get_conn.return_value.__enter__.return_value = conn
        return manager, seen

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("writer", "expected"),
        [
            (None, ("2026-09-29 06:00:00", "archive")),
            (("dim", "Borger"), ("2026-09-29 06:00:00", "dimension", "dim", "Borger")),
        ],
    )
    def test_is_held_back_only_by_the_named_writer(self, writer, expected) -> None:
        """A reader of dim.Borger waits for a dim_Borger run, not for an archive MERGE."""
        manager, seen = self._manager_capturing_sql()
        manager.safe_reader_checkpoint("2026-09-29 06:00:00", writer=writer)
        sql, params = seen[0]
        assert params == expected
        assert sql.count("?") == len(params)

    @pytest.mark.unit
    def test_writer_scope_skips_the_same_table_written_under_another_scope(self) -> None:
        """The SFI store waits for the DSO sync of fhir.Observation, not for its SoF load."""
        manager, seen = self._manager_capturing_sql()
        manager.safe_reader_checkpoint(
            "2026-09-29 06:00:00", writer=("fhir", "Observation"), writer_scope="dso"
        )
        sql, params = seen[0]
        assert params == ("2026-09-29 06:00:00", "fhir_table", "fhir", "Observation", "dso")
        assert "AND [scope] = ?" in sql
        assert sql.count("?") == len(params)


class TestNoBuilderMovesItsCheckpointToTheFinishTime:
    def test_builders_use_the_shared_advance(self) -> None:
        offenders = []
        for path in sorted(_FHIR_DIR.rglob("*.py")):
            rel = path.relative_to(_FHIR_DIR).as_posix()
            if rel in _ALLOWED_BEFORE_READ:
                continue
            source = path.read_text(encoding="utf-8")
            if any(query in source for query in _FINISH_TIME_QUERIES):
                offenders.append(rel)
        assert not offenders, (
            "these builders set their checkpoint to the time they finished; "
            "use DSA.FHIR.utils.fhir_checkpoint.advance_fhir_checkpoint: " + ", ".join(offenders)
        )
