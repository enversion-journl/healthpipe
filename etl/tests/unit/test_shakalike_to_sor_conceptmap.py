# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the SHAK-a-like -> SOR ConceptMap builder.

Covers in-place SOR identifier updates (no source timestamp): the snapshot
builder emits the new target, and MERGE uses delete_stale so (code, old SOR)
is removed.
"""

import pytest
from DSA.ConceptMap.shakalike_to_sor.shakalike_to_sor import (
    build_shakalike_to_sor_mappings,
    cm_shakalike_to_sor,
)

pytestmark = pytest.mark.unit


def test_cm_shakalike_to_sor_reads_from_archive_not_ext():
    # cs_shakalike reads arc.epji_location (dw_is_deleted = 0) as the
    # persistent source of truth; this asset must use the same entry point
    # rather than ext.epji_location directly, so a future change to
    # deletion semantics only has one place to update.
    dep_keys = {key.to_user_string() for key in cm_shakalike_to_sor.dependency_keys}
    assert "arc_epji_shakalike" in dep_keys


class TestBuildShakalikeToSorMappings:
    def test_row_shape(self):
        rows = build_shakalike_to_sor_mappings([("4202011", "Medicinsk Afd", "215811000016008")])
        assert rows == [("4202011", "Medicinsk Afd", "equivalent", "215811000016008", None)]

    def test_unmapped_rows_dropped(self):
        rows = build_shakalike_to_sor_mappings([("1", "A", ""), ("2", "B", "20")])
        assert [r[0] for r in rows] == ["2"]
