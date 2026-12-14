# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Tests for the HAIBA -> FHIR contact relation.

The failures these guard against are all silent: SQL that returns nothing
because a soft-delete flag is NULL rather than 0, a non-deterministic winner
when several contacts qualify, a role wired to the wrong FHIR resource, or a
column named in the SQL but absent from the DDL. None of them raise — they just
produce an empty or arbitrary relation behind a green asset.
"""

import re
from pathlib import Path

import pytest
from DSA.SQL.dm.haiba_kontakt import (
    KONTAKT_TABELLER,
    MATCH_KVALITET,
    build_match_sql,
    haiba_kontakt_assets,
)

pytestmark = pytest.mark.unit

DDL_DIR = Path(__file__).resolve().parents[2] / "infrastructure" / "ddl"
DM_DDL = DDL_DIR / "tables" / "haiba" / "02_dm.sql"

ROLLER = [(t, r) for t in KONTAKT_TABELLER for r in t.roller]
ROLLE_IDS = [f"{t.dm_table}.{r.navn}" for t, r in ROLLER]


def _ddl_columns(table: str) -> set[str]:
    sql = DM_DDL.read_text(encoding="utf-8")
    match = re.search(
        rf"CREATE TABLE \[dm\]\.\[{re.escape(table)}\] \((.*?)\n    \);", sql, re.DOTALL
    )
    assert match, f"no CREATE TABLE block for dm.{table}"
    return set(re.findall(r"^\s{8}\[(\w+)\]\s+\w", match.group(1), re.MULTILINE))


# ------------------------------------------------------------------ columns ---


@pytest.mark.parametrize(("tabel", "rolle"), ROLLER, ids=ROLLE_IDS)
def test_every_role_column_exists_in_the_base_ddl(tabel, rolle):
    """A column named only in the UPDATE fails at runtime, not at import.
    The relation keys live on the fact (direct join out to the contact);
    the match quality lives on egenskaber."""
    fact_declared = _ddl_columns(tabel.dm_table)
    egen_declared = _ddl_columns(tabel.egenskaber_table)
    missing = sorted(set(rolle.fact_columns) - fact_declared)
    assert not missing, f"missing from fact DDL: {missing}"
    missing = sorted(set(rolle.egenskaber_columns) - egen_declared)
    assert not missing, f"missing from egenskaber DDL: {missing}"
    # And never the other way around — a key on egenskaber or a quality on
    # the fact would silently split the relation across the wrong tables.
    assert not set(rolle.fact_columns) & egen_declared
    assert not set(rolle.egenskaber_columns) & fact_declared


def test_only_the_location_role_stores_a_location_id():
    """A responsible unit is an Organization and has no location; storing one
    would imply a precision the match does not have."""
    for tabel in KONTAKT_TABELLER:
        for rolle in tabel.roller:
            if rolle.via == "lokation":
                assert rolle.location_column
            else:
                assert rolle.location_column is None


# ------------------------------------------------------------------- routing ---


def test_location_role_queries_encounter_location_and_its_own_period():
    """The location period is narrower than the encounter period; matching a
    ward stay against the whole admission would over-report."""
    tabel = KONTAKT_TABELLER[0]
    rolle = next(r for r in tabel.roller if r.via == "lokation")
    sql = build_match_sql(tabel, rolle)

    assert "[fhir].[Encounter_Location]" in sql
    assert "[fhir].[Location]" in sql
    assert "location_period_start" in sql
    assert "[fhir].[Organization]" not in sql


def test_organisation_role_matches_the_service_provider():
    tabel = KONTAKT_TABELLER[0]
    rolle = next(r for r in tabel.roller if r.via == "organisation")
    sql = build_match_sql(tabel, rolle)

    assert "[service_provider_id]" in sql
    assert "[fhir].[Organization]" in sql
    assert "[fhir].[Encounter_Location]" not in sql


# --------------------------------------------------------------- soft delete ---


def test_nullable_soft_delete_columns_are_filtered_null_safely():
    """dw_is_deleted is nullable on Encounter, Encounter_Location and Location,
    and the SoF views project NULL whenever the isDeleted extension is absent —
    the normal case. A bare `= 0` drops live rows, and it does so in the
    direction that under-reports a match rather than raising."""
    for tabel, rolle in ROLLER:
        sql = build_match_sql(tabel, rolle)
        for alias in ("e", "el", "l"):
            assert not re.search(
                rf"(?<![\w.]){alias}\.\[dw_is_deleted\]\s*=\s*0", sql
            ), f"{rolle.navn}: {alias}.dw_is_deleted is nullable — coalesce it"
        assert "ISNULL(e.[dw_is_deleted], 0) = 0" in sql


def test_the_sor_lookup_excludes_retracted_units():
    """The unit supplying the SOR code decides tier 1. A retracted Location or
    Organization would keep handing out its code and manufacture exact matches."""
    for tabel, rolle in ROLLER:
        sql = build_match_sql(tabel, rolle)
        if rolle.via == "organisation":
            # NOT NULL DEFAULT 0, and a bare `= 0` matches the filtered index.
            assert "o.[dw_is_deleted] = 0" in sql
        else:
            assert "ISNULL(l.[dw_is_deleted], 0) = 0" in sql


def test_encounter_excludes_retracted_contacts():
    """287,525 encounters are entered-in-error. Linking an infection to a
    retracted contact is worse than reporting no match."""
    for tabel, rolle in ROLLER:
        assert "'entered-in-error'" in build_match_sql(tabel, rolle)


# ------------------------------------------------------------------ matching ---


def test_blank_timestamps_cannot_become_1900():
    """TRY_CONVERT(datetime2, '') returns 1900-01-01, not NULL. A blank start is the
    null sentinel, so without a NULLIF such a row becomes an interval from 1900 to
    forever and matches every case tested against it."""
    for tabel, rolle in ROLLER:
        sql = build_match_sql(tabel, rolle)
        for column in re.findall(r"TRY_CONVERT\(datetime2\(0\), LEFT\((.*?), 19\)\)", sql):
            assert "NULLIF" in column, f"unguarded blank-to-1900 conversion: {column}"
        assert "TRY_CONVERT(datetimeoffset, NULLIF" in sql


def test_winner_is_fully_deterministic():
    """Several contacts can qualify. Without a total ordering the stamped
    encounter would change between runs on unchanged data, and every downstream
    diff would show churn."""
    sql = build_match_sql(*ROLLER[0])
    order = re.search(r"ORDER BY tier, ABS\(dage\), p_start DESC, \[encounter_id\]", sql)
    assert order, "ranking must end in a unique tiebreak column"


def test_every_row_is_rewritten_so_a_rerun_cannot_leave_a_stale_relation():
    """The UPDATE joins with LEFT JOIN and covers the no-match branches, so a
    case that stops matching loses its old encounter instead of keeping it."""
    sql = build_match_sql(*ROLLER[0])
    assert "LEFT JOIN #match" in sql
    assert "'intet_match'" in sql
    assert "'ingen_kontakter'" in sql
    assert "'ingen_borger'" in sql


def test_unresolved_citizens_are_excluded_from_the_candidate_search():
    """dw_ek_Borger = -1 is a sentinel, not a key. Joining on it would link
    every unresolved case to whatever rows share the sentinel."""
    sql = build_match_sql(*ROLLER[0])
    assert "[dw_ek_Borger] <> -1" in sql


@pytest.mark.parametrize(("tabel", "rolle"), ROLLER, ids=ROLLE_IDS)
def test_every_emitted_quality_value_is_documented(tabel, rolle):
    """A value that appears in the SQL but not in MATCH_KVALITET reaches the
    asset metadata undocumented, and a consumer has to guess what it means."""
    sql = build_match_sql(tabel, rolle)
    emitted = set(re.findall(r"THEN '(\w+)'", sql))
    assert emitted <= set(MATCH_KVALITET), sorted(emitted - set(MATCH_KVALITET))


# -------------------------------------------------------------------- assets ---


def test_assets_depend_on_the_dm_rebuild_they_update():
    """The rebuild truncates and reloads; running the stamp first would write
    a relation that the rebuild then discards."""
    names = {a.key.to_user_string() for a in haiba_kontakt_assets}
    assert names == {"dm_haiba_cases_infektion_kontakt", "dm_haiba_cases_ssi_kontakt"}

    for asset in haiba_kontakt_assets:
        deps = {k.to_user_string() for k in asset.asset_deps[next(iter(asset.keys))]}
        assert deps == {asset.key.to_user_string().removesuffix("_kontakt")}


def test_contact_assets_are_registered_in_the_dm_layer():
    from DSA.SQL.dm import all_assets

    for asset in haiba_kontakt_assets:
        assert asset in all_assets
