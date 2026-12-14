# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the requisitioner address and contact columns.

Test feedback from DOL asked for altrnr, adr, adr2, postdi, kontakt, ktosted,
land and by in dim.Rekvirent. The first seven come from arc.ils_rekv; "by" comes
from the new arc.ils_postdi.

Every column takes the same path: joined into stg_dim_Rekvirent from the
archive after the bulk insert, from ONE physical source row per requisitioner.
None of them may be a CodeSystem property: the merge of
codesystem.RekvirentProperties keeps stale rows, so a value the source clears
would survive there forever. For adr/adr2/kontakt, which hold home-patient PII,
that would keep a cleared address on DSO.
"""

from __future__ import annotations

import re
import sys
from datetime import datetime
from pathlib import Path

import DSA.SQL.staging.stg_dim_Rekvirent  # noqa: F401
import pytest
from DSA.CodeSystem.rekvirent.rekvirent import build_rekvirent_hierarchy
from DSA.SQL.common.rekvirent_kontaktinfo import (
    KONTAKTINFO_COLUMNS,
    REKVIRENT_ATTRIBUTES,
)

pytestmark = pytest.mark.unit

_DDL_ROOT = Path(__file__).resolve().parents[2] / "infrastructure" / "ddl"
_DIMS_DDL = _DDL_ROOT / "tables" / "erp" / "02_dims.sql"

# Dimension column -> source column in arc.ils_rekv. bynavn is deliberately
# absent: it is looked up in arc.ils_postdi.
EXPECTED_SOURCE_COLUMNS = {
    "alternativt_rekvirentnummer": "altrnr",
    "adresse": "adr",
    "adresse2": "adr2",
    "land": "land",
    "postnummer": "postdi",
    "kontaktperson": "kontakt",
    "kontosted": "ktosted",
}


_REKV_COLUMNS = ["sgh", "rgrp", "rtyp", "rnr", "navn", "altrnr", "ktosted", "adr", "kontakt"]
_REKV_ROW = ["6000", "A1", "AFD", "0042", "Afdeling A", "ALT42", "KS-9", "Hjemmevej 3", "Anna"]


def _rekvirent_properties(rekv_row=None) -> dict[str, str]:
    """Run the real builder; return the leaf requisitioner concept's properties."""
    _, properties, _ = build_rekvirent_hierarchy(
        [["6000", "Sygehus Lillebælt"]],
        [rekv_row or _REKV_ROW],
        [["A1", "Gruppe A1"]],
        ["sgh", "navn"],
        _REKV_COLUMNS,
        ["rgrp", "navn"],
    )
    return {p["KEY"]: p["VALUE"] for p in properties if p["CODE"] == "RNR_6000_0042"}


def test_every_pivoted_property_is_actually_written():
    """A pivoted property the CodeSystem never writes yields a column that is
    always NULL — exactly the defect dim.Lager.adr/postdi/tlf suffered from."""
    stg = sys.modules["DSA.SQL.staging.stg_dim_Rekvirent"]
    written = set(_rekvirent_properties())
    missing = sorted(set(stg.PROPERTY_COLUMN_MAP) - written)
    assert not missing, f"stg_dim_Rekvirent pivots properties nobody writes: {missing}"


class TestKontaktinfoStaysOutsideTheCodeSystem:
    """codesystem.RekvirentProperties syncs to DSO unmasked and its merge keeps
    stale rows — no address or contact detail may live there."""

    def test_builder_writes_no_kontaktinfo_property(self):
        props = _rekvirent_properties()
        assert set(props) == {"entityType", "sgh", "rgrp", "rtyp", "rnr", "mapCode"}


class TestOneSourceRowPerRequisitioner:
    """arc.ils_rekv has prrowid as its PK but (sgh, rnr) as the logical key.
    The builder must dedupe with the SAME rule as build_kontaktinfo_update_sql's
    ROW_NUMBER (pro2modified DESC, prrowid ASC) — otherwise one dim row could
    take its display from one physical row and its address from another."""

    _COLUMNS = ["sgh", "rgrp", "rtyp", "rnr", "navn", "pro2modified", "prrowid"]

    def _leaf_displays(self, rekv_rows) -> list[str]:
        concepts, _, _ = build_rekvirent_hierarchy(
            [["6000", "Sygehus Lillebælt"]],
            rekv_rows,
            [["A1", "Gruppe A1"]],
            ["sgh", "navn"],
            self._COLUMNS,
            ["rgrp", "navn"],
        )
        return [c["DISPLAY"] for c in concepts if c["CODE"] == "RNR_6000_0042"]

    @pytest.mark.parametrize(
        ("rows", "expected"),
        [
            (
                [
                    ["6000", "A1", "AFD", "0042", "Gammelt navn", datetime(2026, 1, 1), "aaa"],
                    ["6000", "A1", "AFD", "0042", "Nyt navn", datetime(2026, 6, 1), "bbb"],
                ],
                "Nyt navn",
            ),
            (
                [
                    ["6000", "A1", "AFD", "0042", "Række b", datetime(2026, 1, 1), "b"],
                    ["6000", "A1", "AFD", "0042", "Række a", datetime(2026, 1, 1), "a"],
                ],
                "Række a",
            ),
            (
                [
                    ["6000", "A1", "AFD", "0042", "Uden dato", None, "a"],
                    ["6000", "A1", "AFD", "0042", "Med dato", datetime(2026, 1, 1), "b"],
                ],
                "Med dato",
            ),
        ],
        ids=["newest_pro2modified_wins", "lowest_prrowid_wins_a_tie", "dated_beats_undated"],
    )
    def test_one_row_wins_regardless_of_input_order(self, rows, expected):
        assert self._leaf_displays(rows) == [expected]
        assert self._leaf_displays(list(reversed(rows))) == [expected]

    def test_distinct_requisitioners_are_untouched(self):
        rows = [
            ["6000", "A1", "AFD", "0042", "Rekvirent 42", datetime(2026, 1, 1), "a"],
            ["6000", "A1", "AFD", "0043", "Rekvirent 43", datetime(2026, 1, 1), "b"],
        ]
        concepts, _, _ = build_rekvirent_hierarchy(
            [["6000", "Sygehus Lillebælt"]],
            rows,
            [["A1", "Gruppe A1"]],
            ["sgh", "navn"],
            self._COLUMNS,
            ["rgrp", "navn"],
        )
        leaf_codes = {c["CODE"] for c in concepts if c["CODE"].startswith("RNR_")}
        assert leaf_codes == {"RNR_6000_0042", "RNR_6000_0043"}


@pytest.fixture
def staging_module():
    # The package __init__ re-exports the *asset* under the module's own name,
    # so go through sys.modules to reach the module (as test_dim_ilsvare_columns does).
    return sys.modules["DSA.SQL.staging.stg_dim_Rekvirent"]


@pytest.fixture
def dim_module():
    import DSA.SQL.dim.dim_Rekvirent  # noqa: F401

    return sys.modules["DSA.SQL.dim.dim_Rekvirent"]


class TestStagingEnrichment:
    """UPDATE'et der henter adresse-/kontaktoplysninger ind fra arkivet."""

    @pytest.fixture
    def sql(self, staging_module):
        return staging_module.build_kontaktinfo_update_sql()

    def test_reads_from_the_ils_archive_not_the_codesystem(self, sql):
        assert "[arc].[ils_rekv]" in sql
        assert "[arc].[ils_postdi]" in sql
        assert "RekvirentProperties" not in sql

    def test_maps_each_column_to_its_ils_source_column(self, sql):
        """The dimension uses spelled-out names; the translation to the ILS
        abbreviations happens here and is documented in data_lineage."""
        for dim_col, source_col in EXPECTED_SOURCE_COLUMNS.items():
            assert f"stg.[{dim_col}] = NULLIF(LTRIM(RTRIM(r.[{source_col}])), '')" in sql, dim_col
        assert "stg.[bynavn] =" in sql

    def test_joins_on_trim_normalised_sgh_and_rnr(self, sql):
        """The same normalisation as the ref.RekvirentUndtagelse join in
        dim_Rekvirent — otherwise the ILS keys drift apart again."""
        from DSA.SQL.common.ils_clean_code_shared import sql_norm_code

        assert sql_norm_code("stg.[sgh]") in sql
        assert sql_norm_code("stg.[rnr]") in sql

    def test_dedup_rule_matches_the_codesystem_builder(self, sql):
        """One rule on both paths: newest pro2modified, lowest prrowid on ties.
        The Python side is exercised in TestOneSourceRowPerRequisitioner."""
        assert "ORDER BY [pro2modified] DESC, [prrowid] ASC" in sql


class TestDimResolveAndMerge:
    """dim.Rekvirent must carry the columns through resolve and MERGE."""

    def test_merge_updates_every_kontaktinfo_column(self, dim_module):
        sql = dim_module.MERGE_SQL
        for col in KONTAKTINFO_COLUMNS:
            assert f"[{col}] = source.[{col}]" in sql, col

    def test_merge_inserts_every_kontaktinfo_column(self, dim_module):
        sql = dim_module.MERGE_SQL
        insert_branch = sql[sql.index("WHEN NOT MATCHED BY TARGET") :]
        for col in KONTAKTINFO_COLUMNS:
            assert f"[{col}]" in insert_branch, col
            assert f"source.[{col}]" in insert_branch, col


def _declared_type(sql_text: str, column: str) -> str:
    """Extract the declared type of a column from DDL, normalised to NVARCHAR(n)."""
    match = re.search(rf"\[{column}\]\s*\[?(nvarchar)\]?\s*\((\d+)\)", sql_text, re.IGNORECASE)
    assert match, f"no NVARCHAR declaration found for [{column}]"
    return f"{match.group(1).upper()}({match.group(2)})"


class TestDimTableDdl:
    @staticmethod
    def _dim_rekvirent_block() -> str:
        ddl = _DIMS_DDL.read_text()
        block = ddl[ddl.index("CREATE TABLE [dim].[Rekvirent]") :]
        return block[: block.index("ON [PRIMARY]")]

    def test_dim_ddl_width_matches_the_contract(self):
        """sql_type generates the staging DDL; the hand-written dim DDL must
        declare the same width, or the contract silently lies about types."""
        block = self._dim_rekvirent_block()
        for attr in REKVIRENT_ATTRIBUTES:
            assert _declared_type(block, attr.name) == attr.sql_type, attr.name
