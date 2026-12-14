# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Tests for the dm HAIBA layer: SOR resolution to dw_ek_Organisation.

The bugs these guard against are silent — a wrong column name or a missing
COALESCE produces a table full of NULLs or a failed run halfway through a
multi-million-row rebuild.
"""

import re
from pathlib import Path

import pytest
from DSA.SQL.common.dato_dimension import dato_key
from DSA.SQL.dm.haiba import (
    DM_TABLES,
    build_rebuild_sql,
)

pytestmark = pytest.mark.unit

DDL_PATH = (
    Path(__file__).resolve().parents[2]
    / "infrastructure"
    / "ddl"
    / "tables"
    / "haiba"
    / "02_dm.sql"
)


def _ddl_columns(table: str) -> set[str]:
    sql = DDL_PATH.read_text(encoding="utf-8")
    match = re.search(
        rf"CREATE TABLE \[dm\]\.\[{re.escape(table)}\] \((.*?)\n    \);", sql, re.DOTALL
    )
    assert match, f"no CREATE TABLE block for dm.{table}"
    return set(re.findall(r"^\s{8}\[(\w+)\]\s+\w", match.group(1), re.MULTILINE))


def _insert_columns(sql: str, table: str) -> set[str]:
    # Parse the INSERT column list specifically — the statement is preceded by
    # the map mint and the #org build, so splitting on the first SELECT or
    # INSERT picks up the wrong one.
    clause = re.search(
        rf"INSERT INTO \[dm\]\.\[{re.escape(table)}\] " rf"WITH \(TABLOCK\) \(([^)]*)\)",
        sql,
    )
    assert clause, f"no INSERT column list found for dm.{table}"
    return set(re.findall(r"\[(\w+)\]", clause.group(1)))


_MANAGED = {"dw_timestamp_insert", "dw_timestamp_update"}


def _relation_columns(declared: set[str]) -> set[str]:
    """The encounter-relation columns are written afterwards by
    DSA/SQL/dm/haiba_kontakt.py, not by the rebuild — the keys onto the fact,
    the quality onto egenskaber. They are covered by test_haiba_kontakt.py
    instead; listing them here would force the rebuild to insert placeholders
    it has no value for."""
    return {c for c in declared if c.startswith(("encounter_id_", "location_id_", "match_"))}


@pytest.mark.parametrize("t", DM_TABLES, ids=lambda t: t.dm_table)
def test_rebuild_writes_every_column_the_fact_ddl_declares(t):
    """A column in the DDL but missing from the INSERT stays NULL forever;
    one in the INSERT but missing from the DDL fails the run."""
    inserted = _insert_columns(build_rebuild_sql(t), t.dm_table)
    declared = _ddl_columns(t.dm_table)
    assert inserted == declared - _MANAGED - _relation_columns(declared)


@pytest.mark.parametrize("t", DM_TABLES, ids=lambda t: t.dm_table)
def test_rebuild_writes_every_column_the_egenskaber_ddl_declares(t):
    """Same guard for the transaction dimension."""
    inserted = _insert_columns(build_rebuild_sql(t), t.egenskaber_table)
    declared = _ddl_columns(t.egenskaber_table)
    assert inserted == declared - _MANAGED - _relation_columns(declared)


@pytest.mark.parametrize("t", DM_TABLES, ids=lambda t: t.dm_table)
def test_no_cpr_or_org_text_reaches_dm(t):
    """The whole point of the split: raw CPR lives only in map/arc,
    and the organisational text columns live in dim.Organisation. A rebuild
    that writes either has regressed the model. HAI_RegionKode is deliberately
    NOT forbidden — like RegionKode on the agg side it carries the national-
    aggregate distinction and stays on the case egenskaber tables."""
    sql = build_rebuild_sql(t)
    written = _insert_columns(sql, t.dm_table) | _insert_columns(sql, t.egenskaber_table)
    forbidden = {
        "cprnr",
        "ejerforhold",
        "region",
        "Sundhedsinstitution",
        "Matrikel",
        "OverliggendeEnhed",
        "AfdelingAfsnit",
        "HAI_Region",
        "HAI_ejerforhold",
        "HAI_Matrikel",
        "HAI_Sundhedsinstitution",
        "HAI_OverliggendeEnhed",
        "HAI_AfdelingAfsnit",
    }
    assert not written & forbidden


@pytest.mark.parametrize("t", DM_TABLES, ids=lambda t: t.dm_table)
def test_mint_is_append_only(t):
    """A clean_code keeps its dw_ek forever — the mint may only INSERT rows
    that do not exist yet. An UPDATE, DELETE or TRUNCATE against the map would
    re-key history and silently re-point every downstream reference."""
    sql = build_rebuild_sql(t)
    assert f"INSERT INTO [map].[{t.dm_table}] ([clean_code])" in sql
    assert "NOT EXISTS" in sql
    for verb in ("UPDATE [map]", "DELETE", f"TRUNCATE TABLE [map].[{t.dm_table}]"):
        assert verb not in sql, f"mint must be append-only, found: {verb}"
    # The mint must run before the dm inserts that join against it.
    assert sql.index("INSERT INTO [map]") < sql.index("INSERT INTO [dm]")


@pytest.mark.parametrize("t", DM_TABLES, ids=lambda t: t.dm_table)
def test_typed_conversions_guard_the_blank_gotchas(t):
    """TRY_CONVERT(INT, '') returns 0 — a "successful" conversion of a blank,
    so measures need the NULLIF. Dates go through the shared dato_key helper,
    which maps a blank to the 99999998 BLANK sentinel instead of conflating it
    with -1 UNKNOWN — reo_date/HAI_date are structurally blank on real rows.
    The COALESCE is what makes that hold: the extract stores blank NON-KEY
    fields as NULL (iter_rows: `value or None`), and dato_key alone sends
    NULL to -1 — without the fold, every case without a reoperation would
    read as a data problem."""
    sql = build_rebuild_sql(t)
    for src, _, typ in t.measures:
        assert f"TRY_CONVERT({typ}, NULLIF(a.[{src}], ''))" in sql
    for raw, _ in t.date_roles:
        assert dato_key(f"COALESCE(a.[{raw}], N'')") in sql
        assert dato_key(f"a.[{raw}]") not in sql


@pytest.mark.parametrize("t", DM_TABLES, ids=lambda t: t.dm_table)
def test_no_measure_uses_bit(t):
    """TRY_CONVERT(BIT, '2') returns 1 — any non-zero numeric string converts
    "successfully", so the conversion counter provably cannot see a deviating
    encoding behind BIT. TINYINT keeps the deviation visible in the data."""
    for src, _, typ in t.measures:
        assert typ != "BIT", f"{src}: BIT blinds the conversion counter"


@pytest.mark.parametrize("t", DM_TABLES, ids=lambda t: t.dm_table)
def test_blank_sor_never_joins(t):
    """An empty SOR code marks a national aggregate. Without the <> '' guard it
    would join to any dim row with a blank kode instead of falling to -1."""
    sql = build_rebuild_sql(t)
    for raw, _ in t.sor_roles:
        assert f"AND a.[{raw}] <> ''" in sql


@pytest.mark.parametrize("t", DM_TABLES, ids=lambda t: t.dm_table)
def test_org_lookup_includes_only_live_organisations(t):
    """The schema only guarantees kode uniqueness among live rows
    (UQ_dim_Organisation_kode_Live filters on dw_is_deleted = 0): a retired
    organisation keeps its row, and its kode can be reissued under a new key.
    Without the filter the unique index build on #org fails the whole run —
    and new facts could resolve to the retired organisation."""
    sql = build_rebuild_sql(t)
    org_build = sql.split("CREATE UNIQUE CLUSTERED INDEX [IX_org_kode]")[0]
    assert "FROM [dim].[Organisation]\nWHERE [dw_is_deleted] = 0;" in org_build
