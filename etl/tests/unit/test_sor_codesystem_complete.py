# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Unit tests for the date-typed properties of the content-complete SOR CodeSystem.

The generic tree-building helpers (_build_concept_lookup, _build_concept_tree)
are tested in test_sks_codesystem_complete.py.
"""

import pytest
from infrastructure.assets.fhir_codesystem_sks_complete import _build_concept_lookup

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("code", "value", "value_type", "expected"),
    [
        ("openingDate", "2020-01-01", "Date", "2020-01-01"),
        # Type 'dateTime' (mixed-case) is also dispatched to valueDateTime.
        ("closingDate", "2023-12-31", "dateTime", "2023-12-31"),
        # Aidbox rejects 'YYYY-MM-DD HH:MM:SS' and would fail the whole SOR CodeSystem PUT.
        ("closingDate", "2041-05-10 00:00:00", "Date", "2041-05-10"),
    ],
)
def test_date_property_is_emitted_as_a_valid_fhir_value_datetime(code, value, value_type, expected):
    lookup = _build_concept_lookup([("SOR1", "Org")], [("SOR1", code, value, value_type)])
    assert lookup["SOR1"]["property"] == [{"code": code, "valueDateTime": expected}]


@pytest.mark.parametrize("value", ["not-a-date", "", None])
def test_unreadable_date_value_is_skipped_and_other_properties_are_kept(value):
    """One bad row emitted as an invalid valueDateTime would fail the entire PUT."""
    lookup = _build_concept_lookup(
        [("SOR1", "Org")],
        [("SOR1", "closingDate", value, "Date"), ("SOR1", "entityType", "privat", "String")],
    )
    codes = {p["code"] for p in lookup["SOR1"].get("property", [])}
    assert "closingDate" not in codes
    assert "entityType" in codes
