# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Unit tests for the MSSQL extract SQL builders.

Tests validate:
- Config-driven FK mapping produces correct SQL for the dependent/bridge tables
  (relation WHERE clause, including monthly, first-partition and catch-up partitions)
- The single-column and parent date filters
- Cursor column widths for string columns
"""

import pytest
from DSI.connectors.mssql.models import (
    TABLE_TYPE_BRIDGE,
    TABLE_TYPE_DEPENDENT,
    TableConfig,
)
from DSI.connectors.mssql.sql_builders import (
    _build_parent_date_filter,
)
from DSI.connectors.mssql.sql_builders import (
    build_relation_where_clause as _build_relation_where_clause,
)
from DSI.connectors.mssql.sql_builders import (
    build_single_column_date_filter as _build_single_column_date_filter,
)

# ============================================================================
# Config-driven FK mapping tests (relation_extract SQL generation)
# ============================================================================


class TestRelationWhereClause:
    """Tests for config-driven FK mapping in _build_relation_where_clause."""

    def test_sydax_kreditortransaktion_daily(self):
        """Kreditortransaktion: FK through bridge table to Finanspostering."""
        config = TableConfig(
            output_name="ext_kreditortransaktion_sydax",
            source_schema="Kreditor",
            source_table="Kreditortransaktion",
            target_table="kreditortransaktion_sydax",
            description="Test",
            table_type=TABLE_TYPE_DEPENDENT,
            parent_table="Finanspostering",
            parent_partition_col="Bogfoeringsdato",
            fk_column="KreditortransaktionId",
            fk_path=(("FinansposteringKreditorTransRelation", "Finans", "KreditortransaktionId"),),
        )
        result = _build_relation_where_clause(config, "2025-01-15", "SydAX")
        assert result.startswith("EXISTS (")
        assert "FinansposteringKreditorTransRelation" in result
        assert "INNER JOIN" in result
        assert "Finanspostering" in result
        assert "CAST(_parent.Bogfoeringsdato AS DATE) = '2025-01-15'" in result

    def test_sydax_finansposteringkreditortransrelation_daily(self):
        """FinansposteringKreditorTransRelation: bridge with VARCHAR cast."""
        config = TableConfig(
            output_name="ext_finansposteringkreditortransrelation_sydax",
            source_schema="Finans",
            source_table="FinansposteringKreditorTransRelation",
            target_table="sydax_finansposteringkreditortransrelation",
            description="Test",
            table_type=TABLE_TYPE_BRIDGE,
            parent_table="Finanspostering",
            parent_partition_col="Bogfoeringsdato",
            fk_column="FinansposteringId",
            fk_cast="VARCHAR(50)",
            fk_path=(),
        )
        result = _build_relation_where_clause(config, "2025-01-15", "SydAX")
        assert "CAST(FinansposteringId AS VARCHAR(50))" in result
        assert "Finanspostering" in result
        assert "CAST(Bogfoeringsdato AS DATE) = '2025-01-15'" in result

    def test_mysupply_metadata_daily(self):
        """metadata: different FK column names (id → metadata_id)."""
        config = TableConfig(
            output_name="ext_metadata_mysupply",
            source_schema="dbo",
            source_table="metadata",
            target_table="metadata_mysupply",
            description="Test",
            table_type=TABLE_TYPE_DEPENDENT,
            parent_table="statistic_invoice_header",
            parent_partition_col="FakturaDato",
            fk_column="id",
            parent_fk_column="metadata_id",
            fk_path=(),
        )
        result = _build_relation_where_clause(config, "2025-01-15", "MySupply")
        assert "id IN" in result
        assert "metadata_id" in result
        assert "statistic_invoice_header" in result
        assert "FakturaDato = '2025-01-15'" in result


class TestRelationWhereClauseMonthly:
    """Tests for monthly partition support in relation_extract."""

    def test_sydax_kreditortransaktion_monthly(self):
        config = TableConfig(
            output_name="test",
            source_schema="Kreditor",
            source_table="Kreditortransaktion",
            target_table="kreditortransaktion_sydax",
            description="Test",
            table_type=TABLE_TYPE_DEPENDENT,
            parent_table="Finanspostering",
            parent_partition_col="Bogfoeringsdato",
            fk_column="KreditortransaktionId",
            fk_path=(("FinansposteringKreditorTransRelation", "Finans", "KreditortransaktionId"),),
        )
        result = _build_relation_where_clause(config, "2025-01", "SydAX")
        assert "CAST(_parent.Bogfoeringsdato AS DATE) >= '2025-01-01'" in result
        assert "CAST(_parent.Bogfoeringsdato AS DATE) <= '2025-01-31'" in result


class TestRelationWhereClauseFirstPartition:
    """Tests for first-partition upper-bound-only in relation_extract."""

    def test_sydax_first_partition_daily(self):
        config = TableConfig(
            output_name="test",
            source_schema="Kreditor",
            source_table="Kreditortransaktion",
            target_table="kreditortransaktion_sydax",
            description="Test",
            table_type=TABLE_TYPE_DEPENDENT,
            parent_table="Finanspostering",
            parent_partition_col="Bogfoeringsdato",
            fk_column="KreditortransaktionId",
            fk_path=(("FinansposteringKreditorTransRelation", "Finans", "KreditortransaktionId"),),
        )
        result = _build_relation_where_clause(
            config, "2005-01-01", "SydAX", is_first_partition=True
        )
        assert "CAST(_parent.Bogfoeringsdato AS DATE) <= '2005-01-01'" in result
        assert ">=" not in result


class TestRelationWhereClauseScheduledCatchup:
    """Tests for scheduled catchup in relation_extract."""

    def test_sydax_scheduled_catchup(self):
        config = TableConfig(
            output_name="test",
            source_schema="Kreditor",
            source_table="Kreditortransaktion",
            target_table="kreditortransaktion_sydax",
            description="Test",
            table_type=TABLE_TYPE_DEPENDENT,
            parent_table="Finanspostering",
            parent_partition_col="Bogfoeringsdato",
            fk_column="KreditortransaktionId",
            fk_path=(("FinansposteringKreditorTransRelation", "Finans", "KreditortransaktionId"),),
        )
        result = _build_relation_where_clause(
            config, "2025-01-15", "SydAX", is_scheduled_catchup=True
        )
        assert "_parent.[Bogfoeringsdato] >= '2025-01-14 01:00:00'" in result


class TestMissingFKFieldsRaisesError:
    """Missing FK fields on dependent/bridge tables must fail fast."""

    def test_missing_fk_column_raises_valueerror(self):
        config = TableConfig(
            output_name="test",
            source_schema="Kreditor",
            source_table="Kreditortransaktion",
            target_table="kreditortransaktion_sydax",
            description="Test",
            table_type=TABLE_TYPE_DEPENDENT,
            parent_table="Finanspostering",
        )
        with pytest.raises(ValueError, match="missing required FK mapping"):
            _build_relation_where_clause(config, "2025-01-15", "SydAX")

    def test_missing_parent_partition_col_raises_valueerror(self):
        config = TableConfig(
            output_name="test",
            source_schema="dbo",
            source_table="metadata",
            target_table="metadata_mysupply",
            description="Test",
            table_type=TABLE_TYPE_DEPENDENT,
            parent_table="statistic_invoice_header",
            fk_column="id",
        )
        with pytest.raises(ValueError, match="missing required FK mapping"):
            _build_relation_where_clause(config, "2025-01-15", "MySupply")

    def test_full_load_bypasses_fk_check(self):
        """Full load tables should not require FK fields."""
        config = TableConfig(
            output_name="test",
            source_schema="dbo",
            source_table="SomeTable",
            target_table="sometable",
            description="Test",
            table_type=TABLE_TYPE_DEPENDENT,
            parent_table="ParentTable",
            is_full_load=True,
        )
        result = _build_relation_where_clause(config, "2025-01-15", "SydAX")
        assert result is None


# ============================================================================
# MSSQL helper function tests
# ============================================================================


class TestBuildSingleColumnDateFilter:
    @pytest.mark.parametrize(
        ("column", "partition", "kwargs", "expected"),
        [
            ("Bogfoeringsdato", "2025-01-15", {}, "CAST([Bogfoeringsdato] AS DATE) = '2025-01-15'"),
            ("FakturaDato", "2025-01-15", {"is_string_date": True}, "[FakturaDato] = '2025-01-15'"),
            (
                "Bogfoeringsdato",
                "2025-01",
                {},
                "CAST([Bogfoeringsdato] AS DATE) >= '2025-01-01'"
                " AND CAST([Bogfoeringsdato] AS DATE) <= '2025-01-31'",
            ),
            (
                "Bogfoeringsdato",
                "2005-01-01",
                {"is_first_partition": True},
                "CAST([Bogfoeringsdato] AS DATE) <= '2005-01-01'",
            ),
            (
                "Bogfoeringsdato",
                "2025-01-15",
                {"is_scheduled_catchup": True},
                "[Bogfoeringsdato] >= '2025-01-14 01:00:00'",
            ),
        ],
    )
    def test_filter_per_partition_kind(self, column, partition, kwargs, expected):
        assert _build_single_column_date_filter(column, partition, **kwargs) == expected


class TestBuildParentDateFilter:
    """Tests for _build_parent_date_filter used in FK subqueries."""

    @pytest.mark.parametrize(
        ("column", "partition", "source", "kwargs", "expected"),
        [
            (
                "Bogfoeringsdato",
                "2025-01-15",
                "SydAX",
                {},
                "CAST(Bogfoeringsdato AS DATE) = '2025-01-15'",
            ),
            ("FakturaDato", "2025-01-15", "MySupply", {}, "FakturaDato = '2025-01-15'"),
            (
                "Bogfoeringsdato",
                "2025-01",
                "SydAX",
                {},
                "CAST(Bogfoeringsdato AS DATE) >= '2025-01-01'"
                " AND CAST(Bogfoeringsdato AS DATE) <= '2025-01-31'",
            ),
            (
                "FakturaDato",
                "2025-01",
                "MySupply",
                {},
                "FakturaDato >= '2025-01-01' AND FakturaDato <= '2025-01-31'",
            ),
            (
                "Bogfoeringsdato",
                "2005-01-01",
                "SydAX",
                {"is_first_partition": True},
                "CAST(Bogfoeringsdato AS DATE) <= '2005-01-01'",
            ),
            (
                "FakturaDato",
                "2005-01-01",
                "MySupply",
                {"is_first_partition": True},
                "FakturaDato <= '2005-01-01'",
            ),
            (
                "Bogfoeringsdato",
                "2025-01-15",
                "SydAX",
                {"is_scheduled_catchup": True},
                "[Bogfoeringsdato] >= '2025-01-14 01:00:00'",
            ),
            (
                "FakturaDato",
                "2025-01-15",
                "MySupply",
                {"is_scheduled_catchup": True},
                "FakturaDato >= '2025-01-14'",
            ),
        ],
    )
    def test_filter_per_source_and_partition_kind(
        self, column, partition, source, kwargs, expected
    ):
        assert _build_parent_date_filter(column, partition, source, **kwargs) == expected


# ============================================================================
# TableConfig FK field tests
# ============================================================================


@pytest.mark.unit
@pytest.mark.parametrize(
    ("odbc_type_code", "internal_size", "expected"),
    [
        (1, 8, "VARCHAR(8)"),  # SQL_CHAR
        (-8, 8, "NVARCHAR(8)"),  # SQL_WCHAR
        (12, 16, "VARCHAR(16)"),  # SQL_VARCHAR
        (-9, 80, "NVARCHAR(80)"),  # SQL_WVARCHAR
        (1, None, "VARCHAR(8000)"),  # size unknown -> widen, never CHAR(1)
        (-8, 0, "NVARCHAR(4000)"),
    ],
)
def test_cursor_desc_string_columns_keep_their_width(odbc_type_code, internal_size, expected):
    """A dropped col_size used to yield CHAR(1), truncating every custom-query extract."""
    from DSI.connectors.mssql.extractor import MssqlExtractor, create_ext_table_ddl

    desc = ("sgh", odbc_type_code, None, internal_size, None, None, True)
    columns_info = [MssqlExtractor._map_cursor_desc_to_columns_info(desc)]

    ddl = create_ext_table_ddl("t", columns_info, [], [None])

    assert f"[sgh] {expected} NULL" in ddl
