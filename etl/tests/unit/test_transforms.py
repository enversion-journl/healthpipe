# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Unit tests for transform functions and utilities.
"""

import logging
from datetime import date, datetime

import pytest
from DSA.FHIR.utils.fhir_utils import fhir_date
from DSA.FHIR.utils.ifdb.transforms import (
    ifdb_datetime_to_fhir,
    parse_xml_compact_datetime_safe,
    to_fhir_instant,
)
from DSI.connectors.mssql.extractor import clean_ils_data as _clean_ils_data


@pytest.mark.unit
def test_fhir_date_conversion():
    """Test FHIR date conversion utility."""
    from datetime import date, datetime

    # Test with date object
    # fhir_date returns a FHIR Date object which validates to string format
    test_date = date(1990, 1, 1)
    result = fhir_date(test_date)
    assert str(result) == "1990-01-01" or result == "1990-01-01"

    # Test with datetime object
    test_datetime = datetime(1990, 1, 1, 12, 30, 0)
    result = fhir_date(test_datetime)
    assert str(result) == "1990-01-01" or result == "1990-01-01"

    # Test with string
    result = fhir_date("1990-01-01")
    assert str(result) == "1990-01-01" or result == "1990-01-01"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("convert", "value", "expected"),
    [
        (ifdb_datetime_to_fhir, datetime(2025, 1, 15, 8, 30), "2025-01-15T08:30:00+01:00"),
        (ifdb_datetime_to_fhir, datetime(2025, 7, 1, 8, 30), "2025-07-01T08:30:00+02:00"),
        (ifdb_datetime_to_fhir, "2025-10-26 02:30:00", "2025-10-26T02:30:00+02:00"),
        (ifdb_datetime_to_fhir, "2025-10-26 03:00:00", "2025-10-26T03:00:00+01:00"),
        (ifdb_datetime_to_fhir, "2025-03-30T02:30:00", "2025-03-30T02:30:00+01:00"),
        (ifdb_datetime_to_fhir, "2025-03-30T03:00:00", "2025-03-30T03:00:00+02:00"),
        (ifdb_datetime_to_fhir, "16MAY2025:11:39:05", "2025-05-16T11:39:05+02:00"),
        (ifdb_datetime_to_fhir, "2025-01-15 00:00:00", "2025-01-15T00:00:00+01:00"),
        (ifdb_datetime_to_fhir, "2025-01-15T08:30:00+00:00", "2025-01-15T08:30:00+00:00"),
        (ifdb_datetime_to_fhir, "2025-01-15", "2025-01-15"),
        (ifdb_datetime_to_fhir, date(2025, 7, 1), "2025-07-01"),
        (ifdb_datetime_to_fhir, "  ", None),
        (to_fhir_instant, "2025-07-01", "2025-07-01T00:00:00+02:00"),
        (parse_xml_compact_datetime_safe, "202607011423", "2026-07-01T14:23:00+02:00"),
        (parse_xml_compact_datetime_safe, "20260701142305", "2026-07-01T14:23:05+02:00"),
        (parse_xml_compact_datetime_safe, "20260701", "2026-07-01"),
    ],
)
def test_ifdb_timestamp_gets_danish_offset(convert, value, expected):
    assert convert(value) == expected


@pytest.mark.unit
@pytest.mark.parametrize(
    "value", ["15-01-2025 08:30", "32JAN2025:08:30:00", "202613011423", "1025-07-01 08:30:00"]
)
def test_unparseable_ifdb_timestamp_is_logged_and_left_empty(value, caplog):
    with caplog.at_level(logging.WARNING):
        result = parse_xml_compact_datetime_safe(value)
    assert result is None
    assert value in caplog.text


@pytest.mark.unit
def test_clean_ils_data_handles_invalid_numeric_strings():
    """Test that _clean_ils_data handles strings ending with .0 that are not valid numbers."""
    # Test data that reproduces the error: string ending with .0 but containing text
    test_data = [
        ("Tecnis Toric. Cyl 3.75/ +25.0",),  # This caused the ValueError - should remain unchanged
        ("123.0",),  # Valid numeric string that should be cleaned
        ("abc.0",),  # Invalid numeric string ending with .0 - should remain unchanged
        ("456.789",),  # Valid float string - should be converted to float
        ("normal_text",),  # Regular string - should remain unchanged
    ]

    column_descriptions = [("test_column", None, None, None, None, None, None)]

    # This should not raise an exception
    result = _clean_ils_data(test_data, column_descriptions)

    # Verify the results
    assert len(result) == 5

    # Check specific transformations
    assert result[0] == ("Tecnis Toric. Cyl 3.75/ +25.0",)  # Should remain unchanged
    assert result[1] == ("123",)  # Should be cleaned (removed .0)
    assert result[2] == ("abc.0",)  # Should remain unchanged (invalid number)
    assert result[3] == ("456.789",)  # Non-integer float string stays as-is
    assert result[4] == ("normal_text",)  # Should remain unchanged
