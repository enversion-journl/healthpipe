# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the dim.ILSBruger chain.

The chain's contract is its column set: staging, the dim MERGE, the DDL and the
lineage YAML must name the same columns.
"""

import re
import sys
from pathlib import Path

import DSA.SQL.dim.dim_ILSBruger  # noqa: F401
import DSA.SQL.staging.stg_dim_ILSBruger  # noqa: F401
import pytest
import yaml
from DSA.SQL.common.ilsbruger_map_guard import check_ilsbruger_mapped

pytestmark = [pytest.mark.unit, pytest.mark.erp]

_stg = sys.modules["DSA.SQL.staging.stg_dim_ILSBruger"]
_dim = sys.modules["DSA.SQL.dim.dim_ILSBruger"]

ETL = Path(__file__).resolve().parents[2]
LINEAGE = ETL / "data_lineage" / "dim" / "dim_ILSBruger.yml"
DIMS_DDL = ETL / "infrastructure" / "ddl" / "tables" / "erp" / "02_dims.sql"


def _ddl_columns() -> list[str]:
    ddl = DIMS_DDL.read_text(encoding="utf-8")
    body = re.search(r"CREATE TABLE \[dim\]\.\[ILSBruger\] \((.*?)\n\) ON", ddl, re.S)
    assert body, "CREATE TABLE [dim].[ILSBruger] not found"
    return re.findall(r"^\s+\[(\w+)\]", body.group(1), re.M)


def _staged_columns() -> list[str]:
    select = _stg.BUILD_SQL.split("INTO [stg].[dim_ILSBruger]")[0].rsplit("SELECT", 1)[1]
    return [
        re.search(r"(\w+)\s*$", line.strip().rstrip(",")).group(1)
        for line in select.strip().splitlines()
    ]


class TestColumnContract:
    def test_staging_matches_dim_attributes(self):
        assert _staged_columns() == list(_dim.ATTRIBUTE_COLUMNS)

    def test_ddl_holds_key_attributes_and_audit(self):
        expected = [
            "dw_ek_ILSBruger",
            *_dim.ATTRIBUTE_COLUMNS,
            "dw_timestamp_insert",
            "dw_timestamp_update",
        ]
        assert _ddl_columns() == expected

    def test_lineage_documents_every_non_audit_column(self):
        cols = yaml.safe_load(LINEAGE.read_text(encoding="utf-8"))["dso_lineage"]["Columns"]
        assert list(cols) == ["dw_ek_ILSBruger", *_dim.ATTRIBUTE_COLUMNS]


def test_staging_reads_the_archive_not_ext():
    assert "[ext]." not in _stg.BUILD_SQL


def test_candidate_delta_binds_one_checkpoint_with_margin_and_full_load_none():
    # Delta reads dw_timestamp_update > checkpoint - 2 days; full_load reads all.
    delta_sql = _stg.build_udledt_sql(delta=True)
    assert delta_sql.count("?") == 1
    assert re.search(r"DATEADD\(\s*DAY\s*,\s*-2\b", delta_sql, re.I)
    assert "?" not in _stg.build_udledt_sql(delta=False)
    # One branch per archive table, joined by UNION ALL. ils_lev, ils_lafth and ils_vare are
    # read in full because dim.ILSLeverandoer and dim.Aftale restage every row on every run
    # and dim.ILSVare restages unchanged items through the hub (beslutningslog_ilsbruger.md);
    # every other archive keeps the delta filter.
    # The set is a literal, so changing UDLEDT_ALTID_FULDT cannot change what this test
    # expects.
    read_in_full = {"ils_lev", "ils_lafth", "ils_vare"}
    after_insert = delta_sql.split("INSERT INTO #ILSBruger_vaerdier", 1)[1]
    inserts = after_insert.split("OPTION (RECOMPILE)")[0]
    parts = re.split(r"\bUNION ALL\b", inserts)
    branches = {re.search(r"SELECT DISTINCT N'(\w+)'", part).group(1): part for part in parts}
    # One branch per table, so the scan below cannot pass vacuously.
    assert len(parts) == len(branches) == len(_stg.UDLEDT_KILDER)
    assert sorted(branches) == sorted(table for table, _ in _stg.UDLEDT_KILDER)
    for table, branch in branches.items():
        filtered = bool(re.search(r"dw_timestamp_update\s*>\s*@fra", branch, re.I))
        assert filtered == (table not in read_in_full), table
    # The candidate sources are every user role, the cascade roles ordh.bd_oprid and
    # indkob.godkbruger included. A source missing here leaves its values unminted, and
    # the fact fails on them.
    read_columns = {
        (table, column)
        for table, branch in branches.items()
        for column in re.findall(r"\bt\.\[(\w+)\]", branch)
    }
    assert read_columns == {
        ("ils_ordh", "bruger"),
        ("ils_ordvare", "oprini"),
        ("ils_ordvare", "bruger"),
        ("ils_udlev", "bruger"),
        ("ils_indkob", "bruger"),
        ("ils_ordvlev", "bruger"),
        ("ils_vare", "oprbruger"),
        ("ils_lev", "oprbruger"),
        ("ils_lev", "bruger"),
        ("ils_lafth", "bruger"),
        ("ils_ordh", "bd_oprid"),
        ("ils_indkob", "godkbruger"),
    }


def test_merge_source_holds_zz_oper_users_only():
    # An inferred row never overwrites a real user. A candidate can share a retired real
    # user's clean code, so it must not reach the MERGE.
    assert re.search(r"WHERE\s+stg\.er_udledt\s*=\s*0", _dim.RESOLVE_SQL, re.I)


@pytest.mark.parametrize(
    "join, first, second",
    [
        (_stg.sql_join_ilsbruger_initialrolle, "bruger x_init", "bruger_id_vinder x_id"),
        (_stg.sql_join_ilsbruger_kaskade, "bruger_id_vinder x_id", "bruger x_init"),
    ],
)
def test_role_lookup_order(join, first, second):
    # Initials roles try initials first, cascade roles bruger-id first; the second join
    # only fires when the first found nobody.
    sql = join("v", "x")
    assert sql.index(first) < sql.index(second)
    first_alias = first.split()[1]
    assert re.search(rf"{first_alias}\.initialer\s+IS\s+NULL", sql.split(second)[1], re.I)


class _FakeCursor:
    def __init__(self, row):
        self.row, self.sql = row, None

    def execute(self, sql):
        self.sql = sql

    def fetchone(self):
        return self.row


@pytest.mark.parametrize("row, raises", [((0, None), False), ((0, 3), True)])
def test_check_ilsbruger_mapped_raises_only_on_unmapped(row, raises):
    cols = ("clean_code_ILSBruger_a", "clean_code_ILSBruger_b")
    cursor = _FakeCursor(row)
    if raises:
        with pytest.raises(ValueError, match=r"3 clean_code_ILSBruger_b.*full_load"):
            check_ilsbruger_mapped(cursor, "fct_X", "[stg].[fct_X]", cols)
    else:
        check_ilsbruger_mapped(cursor, "fct_X", "[stg].[fct_X]", cols)
