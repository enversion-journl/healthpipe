# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

from unittest.mock import MagicMock

import pytest
from DSA.SQL.checks.discovery import (
    discover_dw_ek_columns,
    parse_dim_name,
    sentinel_literal,
)

pytestmark = pytest.mark.unit


class TestParseDimName:
    @pytest.mark.parametrize(
        ("column", "expected"),
        [
            ("dw_ek_Kreditor", ("Kreditor", None)),
            ("dw_ek_Dato_Godkendelses", ("Dato", "Godkendelses")),
            ("dw_ek_Org_MarkoerA", ("Org", "MarkoerA")),
            ("SomeOtherColumn", None),
            ("dw_ek_", None),
        ],
    )
    def test_parse_dim_name(self, column, expected):
        assert parse_dim_name(column) == expected


class TestDiscoverDwEkColumns:
    def test_discovers_columns_across_schemas(self):
        cursor = MagicMock()
        cursor.fetchall.return_value = [
            ("fct", "Postering", "dw_ek_Kreditor", "int"),
            ("fct", "Postering", "dw_ek_Dato_Godkendelse", "int"),
            ("dim", "Kreditor", "dw_ek_Kreditor", "int"),
        ]
        result = discover_dw_ek_columns(cursor, ["fct", "dim", "map"])
        assert len(result) == 3
        assert result[0]["dim_name"] == "Kreditor"
        assert result[0]["role_suffix"] is None
        assert result[1] == {
            "schema": "fct",
            "table": "Postering",
            "column": "dw_ek_Dato_Godkendelse",
            "dim_name": "Dato",
            "role_suffix": "Godkendelse",
            "data_type": "int",
        }

    def test_skips_non_matching_columns(self):
        cursor = MagicMock()
        cursor.fetchall.return_value = [
            ("fct", "Postering", "NOT_A_KEY_Column", "bigint"),
        ]
        result = discover_dw_ek_columns(cursor, ["fct"])
        assert len(result) == 0


class TestSentinelLiteral:
    @pytest.mark.parametrize(
        ("data_type", "expected"),
        [("int", "-1"), ("bigint", "-1"), ("varchar", "'-1'"), ("nvarchar", "'-1'")],
    )
    def test_sentinel_literal(self, data_type, expected):
        assert sentinel_literal(data_type) == expected
