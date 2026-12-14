# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Contract tests for fhir.SFI_datapoint_store ↔ consumer view ↔ refresh asset.

Verifies column parity between the store, its consumer view and the refresh insert.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
STORE_DDL = REPO_ROOT / "infrastructure" / "ddl" / "tables" / "fhir" / "02_sfi_datapoint_store.sql"
VIEWS_DDL = REPO_ROOT / "infrastructure" / "ddl" / "views" / "fhir" / "01_vw_fhir.sql"
REFRESH_PY = REPO_ROOT / "DSO" / "load" / "refresh_sfi_datapoint.py"

STORE_INTERNAL_COLUMNS = frozenset({"sfi_datapoint_id", "refreshed_at"})
STORE_COMPUTED_COLUMNS = frozenset()


def _extract_bracket_columns(sql_block: str) -> list[str]:
    return re.findall(r"\[(\w+)\]", sql_block)


def _extract_store_table_columns(store_ddl: str) -> set[str]:
    # Tabellen ligger på et partitionsskema (ON [ps_...]([occurred_at_dt])); arbejdstabellen
    # i samme fil har sit eget CREATE TABLE og rammes ikke af det navnebundne mønster.
    match = re.search(
        r"CREATE TABLE \[fhir\]\.\[SFI_datapoint_store\]\s*\((.*?)\)\s*ON \[",
        store_ddl,
        re.DOTALL | re.IGNORECASE,
    )
    assert match, "Could not parse SFI_datapoint_store CREATE TABLE"
    cols: set[str] = set()
    for line in match.group(1).splitlines():
        col_match = re.match(r"\s*\[(\w+)\]", line)
        if col_match:
            cols.add(col_match.group(1))
    return cols


def _extract_consumer_view_columns(views_ddl: str) -> list[str]:
    match = re.search(
        r"CREATE OR ALTER VIEW \[fhir\]\.\[SFI_datapoint\]\s+AS\s+SELECT(.+?)FROM \[fhir\]\.\[SFI_datapoint_store\]",
        views_ddl,
        re.DOTALL | re.IGNORECASE,
    )
    assert match, "Could not parse fhir.SFI_datapoint consumer view"
    return _extract_bracket_columns(match.group(1))


def _extract_refresh_insert_columns(refresh_py: str) -> list[str]:
    match = re.search(
        r'_REFRESH_INSERT_COLUMNS = """(.+?)"""',
        refresh_py,
        re.DOTALL,
    )
    assert match, "Could not parse _REFRESH_INSERT_COLUMNS"
    return _extract_bracket_columns(match.group(1))


@pytest.fixture(scope="module")
def store_ddl() -> str:
    return STORE_DDL.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def views_ddl() -> str:
    return VIEWS_DDL.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def refresh_py() -> str:
    return REFRESH_PY.read_text(encoding="utf-8")


@pytest.mark.unit
class TestSfiDatapointStoreContract:
    def test_consumer_view_columns_match_store_minus_internal(self, store_ddl: str, views_ddl: str):
        store_cols = _extract_store_table_columns(store_ddl)
        consumer_cols = _extract_consumer_view_columns(views_ddl)
        expected = sorted(store_cols - STORE_INTERNAL_COLUMNS)
        assert sorted(consumer_cols) == expected, (
            "Consumer view must expose all store columns except internal ones "
            f"(missing={set(expected) - set(consumer_cols)}, "
            f"extra={set(consumer_cols) - set(expected)})"
        )

    def test_refresh_insert_columns_match_store_minus_identity_and_computed(
        self, store_ddl: str, refresh_py: str
    ):
        store_cols = _extract_store_table_columns(store_ddl)
        insert_cols = _extract_refresh_insert_columns(refresh_py)
        expected = sorted(store_cols - {"sfi_datapoint_id"} - STORE_COMPUTED_COLUMNS)
        assert sorted(insert_cols) == expected, (
            "Refresh INSERT must list all writable store columns "
            f"(missing={set(expected) - set(insert_cols)}, "
            f"extra={set(insert_cols) - set(expected)})"
        )


MIGRATIONS_DIR = REPO_ROOT / "infrastructure" / "ddl" / "migrations"

_DELTA_DISCOVERY_TABLES = (
    "Observation",
    "QuestionnaireResponse",
    "QuestionnaireResponse_item",
)


class TestDeltaDiscoveryDdlSync:
    """The sargable delta-discovery SQL in refresh_sfi_datapoint.py depends on
    DW_Timestamp_Effective existing on all three source tables."""

    @pytest.mark.unit
    def test_audit_column_migrations_drop_and_readd_computed_column(self):
        """ALTER COLUMN on dw_timestamp_insert/update requires dropping dw_timestamp_effective first.

        The persisted computed column depends on both audit columns, so SQL Server
        rejects the ALTER with error 5074 ("The column 'dw_timestamp_effective' is
        dependent on column 'dw_timestamp_insert'"). Any migration retrofitting the
        audit columns must drop the computed column (and its index) first and
        recreate it afterwards.
        """
        altered = 0
        for migration in sorted(MIGRATIONS_DIR.glob("*.sql")):
            sql = migration.read_text(encoding="utf-8")
            for table in _DELTA_DISCOVERY_TABLES:
                alter = re.search(
                    rf"ALTER TABLE \[?fhir\]?\.\[?{table}\]? ALTER COLUMN "
                    rf"\[?dw_timestamp_(?:insert|update)\b",
                    sql,
                )
                if alter is None:
                    continue
                altered += 1
                drop = re.search(
                    rf"ALTER TABLE \[?fhir\]?\.\[?{table}\]? DROP COLUMN "
                    rf"\[?dw_timestamp_effective\b",
                    sql,
                )
                add = re.search(
                    rf"ALTER TABLE \[?fhir\]?\.\[?{table}\]? ADD \[?dw_timestamp_effective\b",
                    sql,
                )
                assert drop is not None, (
                    f"{migration.name} alters fhir.{table} audit columns without dropping "
                    "the dependent dw_timestamp_effective computed column (SQL Server error 5074)"
                )
                assert add is not None, (
                    f"{migration.name} drops dw_timestamp_effective on fhir.{table} "
                    "without recreating it"
                )
                assert drop.start() < alter.start(), (
                    f"{migration.name} drops dw_timestamp_effective on fhir.{table} "
                    "after the ALTER COLUMN instead of before it"
                )
                assert add.start() > alter.start(), (
                    f"{migration.name} recreates dw_timestamp_effective on fhir.{table} "
                    "before the ALTER COLUMN instead of after it"
                )
        assert altered, "no audit-column ALTER found in any migration — the scan is broken"
