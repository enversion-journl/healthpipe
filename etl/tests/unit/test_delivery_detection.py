# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for file-delivery detection.

Covers the contract from drg_leverancedetektion_beslutningsnotat.md:
  - the unit lives in the DFMState key, the identity in the value
  - one identity format readable across both delivery formats (DRG tar.bz2,
    HAIBA loose CSV), where string order == chronological order
  - "new delivery" loads, "same delivery" is a no-op
  - a missing cadence is a loud error, never a silent third bucket
  - the round trip works through the EXISTING DfmManager API — no DFM
    extension is needed, which is the point
"""

from contextlib import contextmanager
from datetime import date, datetime
from unittest.mock import MagicMock

import pytest
from core.dfm_manager import DfmManager
from DSI.connectors.delivery_detection import (
    DELIVERY_SCHEMA,
    DELIVERY_TARGET_TYPE,
    MAX_UNIT_LENGTH,
    delivery_identity,
    delivery_unit,
    is_new_delivery,
)
from DSI.csv_files.drg import drg_delivery_unit

pytestmark = pytest.mark.unit


class FakeCursor:
    def __init__(self, fetchone_results=None):
        self.executed = []
        self.executed_params = []
        self._fetchone_results = list(fetchone_results or [])
        self._call_idx = 0

    def execute(self, sql, params=None):
        self.executed.append(sql)
        self.executed_params.append(params)

    def fetchone(self):
        if self._call_idx < len(self._fetchone_results):
            result = self._fetchone_results[self._call_idx]
            self._call_idx += 1
            return result
        return None

    def close(self):
        pass


class FakeConnection:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor

    def commit(self):
        pass


def _make_dfm(fetchone_results=None):
    cursor = FakeCursor(fetchone_results)
    mssql = MagicMock()

    @contextmanager
    def _get_conn():
        yield FakeConnection(cursor)

    mssql.get_connection = _get_conn
    context = MagicMock()
    context.run_id = "test-run"
    return DfmManager(mssql, context), cursor


# ===========================================================================
# Unit naming
# ===========================================================================


class TestDeliveryUnit:
    @pytest.mark.parametrize(
        ("leverancetype", "takstsystem", "kadence", "unit"),
        [
            # The leverancetype is the PREFIX, so a reset matching 'drg[_]leverance[_]%'
            # never also wipes psyk's rows.
            ("DRG", "T26", "M", "drg_leverance_T26_M"),
            ("DRGPSYK", "T26", "M", "drgpsyk_leverance_T26_M"),
            # A shared checkpoint would let M push past a pending U forever.
            ("DRG", "T26", "U", "drg_leverance_T26_U"),
            # Rollover: T27 is just another unit — no DDL, no registration.
            ("DRG", "T27", "M", "drg_leverance_T27_M"),
        ],
    )
    def test_drg_unit_carries_leverancetype_takstsystem_and_kadence(
        self, leverancetype, takstsystem, kadence, unit
    ):
        assert drg_delivery_unit(leverancetype, takstsystem, kadence) == unit

    def test_a_second_source_builds_its_unit_the_same_way(self):
        """The shared module names no source system — each one passes its own
        parts, so adding a source never edits this module."""
        assert delivery_unit("haiba", "SSI_HIP", "cases") == "haiba_leverance_SSI_HIP_cases"
        assert delivery_unit("udredningsret", "1083") == "udredningsret_leverance_1083"

    @pytest.mark.parametrize(
        ("leverancetype", "takstsystem", "kadence", "match"),
        [
            # kadence is the JOB's; a file without a cadence letter is mapped to the
            # M bucket by the monthly job's file filter, not by a None key.
            ("DRG", "T24", None, "kadence"),
            ("DRG", "T26", "X", "kadence"),
            ("DRGSOMATIK", "T26", "M", "leverancetype"),
            ("DRG", "2026", "M", "takstsystem"),
        ],
    )
    def test_malformed_drg_unit_is_refused(self, leverancetype, takstsystem, kadence, match):
        with pytest.raises(ValueError, match=match):
            drg_delivery_unit(leverancetype, takstsystem, kadence)

    @pytest.mark.parametrize(
        ("parts", "match"),
        [
            (("drg", None), "None part"),
            (("drg",), "at least one unit part"),
            (("drg", "X" * MAX_UNIT_LENGTH), "meta.DFMState.table_name"),
        ],
    )
    def test_malformed_unit_is_refused(self, parts, match):
        with pytest.raises(ValueError, match=match):
            delivery_unit(*parts)


# ===========================================================================
# Identity
# ===========================================================================


class TestDeliveryIdentity:
    def test_drg_identity_is_the_packaging_timestamp(self):
        assert delivery_identity(datetime(2026, 8, 18, 11, 45, 49)) == "2026-08-18T11:45:49"

    def test_haiba_identity_is_delivery_date_then_mtime(self):
        identity = delivery_identity(date(2026, 8, 15), datetime(2026, 8, 16, 7, 12, 33))
        assert identity == "2026-08-15|2026-08-16T07:12:33"

    def test_same_day_files_are_ordered_by_time(self):
        """Full timestamp, not date: two files can land on the same date."""
        first = delivery_identity(datetime(2026, 8, 18, 3, 0, 0))
        second = delivery_identity(datetime(2026, 8, 18, 23, 0, 0))
        assert first < second

    def test_non_temporal_component_is_refused(self):
        with pytest.raises(TypeError, match="date or datetime"):
            delivery_identity("2026-08-18")

    def test_empty_identity_is_refused(self):
        with pytest.raises(ValueError, match="at least one component"):
            delivery_identity()


# ===========================================================================
# The decision itself
# ===========================================================================


class TestIsNewDelivery:
    @pytest.mark.parametrize(
        ("checkpoint", "identity", "expected"),
        [
            pytest.param(None, "2026-08-18T11:45:49", True, id="first-run-loads"),
            # The whole point: a rerun against the same file reads nothing.
            pytest.param("2026-08-18T11:45:49", "2026-08-18T11:45:49", False, id="same-is-no-op"),
            pytest.param("2026-08-17T19:24:38", "2026-08-18T11:45:49", True, id="newer-loads"),
            pytest.param("2026-08-18T11:45:49", "2026-08-17T19:24:38", False, id="older-skipped"),
        ],
    )
    def test_only_a_newer_delivery_loads(self, checkpoint, identity, expected):
        assert is_new_delivery(checkpoint, identity) is expected

    def test_shape_change_is_loud(self):
        """Comparing a one-component identity with a two-component one is
        meaningless; returning True would re-ingest forever."""
        with pytest.raises(ValueError, match="shape changed"):
            is_new_delivery("2026-08-18T11:45:49", "2026-08-15|2026-08-16T07:12:33")

    def test_empty_identity_is_refused(self):
        with pytest.raises(ValueError, match="non-empty"):
            is_new_delivery(None, "")


# ===========================================================================
# DfmManager API
# ===========================================================================


class TestUsesTheExistingDfmApi:
    """No DfmManager extension: the delivery checkpoint is an ordinary
    DFMState row addressed through the framework's existing get/set."""

    def test_get_reads_the_dfm_schema_row(self):
        dfm, cursor = _make_dfm(fetchone_results=[("2026-08-18T11:45:49",)])
        unit = drg_delivery_unit("DRG", "T26", "M")

        value = dfm.get_checkpoint(DELIVERY_SCHEMA, unit, target_type=DELIVERY_TARGET_TYPE)

        assert value == "2026-08-18T11:45:49"
        assert cursor.executed_params[0] == ("staging", "archive", DELIVERY_SCHEMA, unit)

    def test_set_binds_the_identity_as_the_checkpoint_value(self):
        dfm, cursor = _make_dfm()
        unit = drg_delivery_unit("DRG", "T26", "M")
        identity = delivery_identity(datetime(2026, 8, 18, 11, 45, 49))

        dfm.set_checkpoint(DELIVERY_SCHEMA, unit, value=identity, target_type=DELIVERY_TARGET_TYPE)

        assert "MERGE" in cursor.executed[0]
        assert identity in cursor.executed_params[0]
        assert unit in cursor.executed_params[0]
        assert "archive" in cursor.executed_params[0]

    def test_an_unknown_target_type_is_refused(self):
        """A typo would not fail against the database — it would create a
        second row under a key nothing else ever reads."""
        dfm, _ = _make_dfm(fetchone_results=[None])
        with pytest.raises(ValueError, match="not a known target type"):
            dfm.get_checkpoint(DELIVERY_SCHEMA, "x_leverance_T26_M", target_type="arkiv")
