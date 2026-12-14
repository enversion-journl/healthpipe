# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the ILS sgh/lgr/rnr CleanCode contracts.

Both maps hold members at two levels — ``SGH_{sgh}`` for the hospital and
``SGH_{sgh}_LGR_{lgr}`` / ``SGH_{sgh}_RNR_{rnr}`` below it — and both mint the
child segment raw.  So the fact-side key is raw — trim-only, never de-spaced
or case-folded — falls back to the hospital-level member when the child code is
not stated, and is NULL when there is no hospital to resolve against.
"""

import pytest
from DSA.SQL.common.ils_clean_code_shared import (
    sql_clean_code_lager,
    sql_clean_code_rekvirent,
    sql_norm_code,
)
from DSA.SQL.staging.pre_stg_AfdelingLagerbeholdning_ils import (
    LAGER_CLEAN_CODE_SQL as AFD_LAGERBEH_LAGER_SQL,
)
from DSA.SQL.staging.pre_stg_AfdelingLagerbeholdning_ils import (
    REKVIRENT_CLEAN_CODE_SQL as AFD_LAGERBEH_REKVIRENT_SQL,
)
from DSA.SQL.staging.pre_stg_Lagerbeholdning_ils import (
    LAGER_CLEAN_CODE_SQL as LAGERBEH_LAGER_SQL,
)
from DSA.SQL.staging.pre_stg_Vareudlevering_ils import (
    LAGER_CLEAN_CODE_SQL,
    REKVIRENT_CLEAN_CODE_SQL,
)

# ---------------------------------------------------------------------------
# Shared SQL expression builders
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_norm_code_trims_only_and_nulls_blanks():
    expr = sql_norm_code("src.lgr")
    assert "LTRIM(RTRIM(CAST(src.lgr AS NVARCHAR(50))))" in expr
    # A blank code is "not stated", not a key segment.
    assert expr.startswith("NULLIF(")
    assert expr.endswith(", '')")


@pytest.mark.unit
def test_norm_code_never_reshapes_the_value():
    """The map mints the segment strip-only; anything stricter fabricates a key.

    REPLACE(v,' ','') made the genuine map.Rekvirent member
    SGH_6000_RNR_SLB TELE unreachable, and UPPER is redundant under the
    Danish_Norwegian_CI_AS collation.
    """
    for expr in (sql_norm_code("sgh"), sql_clean_code_lager(), sql_clean_code_rekvirent()):
        assert "REPLACE(" not in expr
        assert "UPPER(" not in expr


@pytest.mark.unit
@pytest.mark.parametrize(
    ("expr", "prefix"),
    [(sql_clean_code_lager(), "LGR"), (sql_clean_code_rekvirent(), "RNR")],
)
def test_keys_are_raw_never_padded_or_truncated(expr, prefix):
    """Padding fabricates keys the maps never hold; truncation corrupts long codes."""
    assert f"'_{prefix}_' + " in expr
    assert "REPLICATE" not in expr
    assert "RIGHT(" not in expr
    assert "LEN(" not in expr


@pytest.mark.unit
@pytest.mark.parametrize(
    ("expr", "prefix"),
    [(sql_clean_code_lager(), "LGR"), (sql_clean_code_rekvirent(), "RNR")],
)
def test_keys_fall_back_to_the_hospital_level_member(expr, prefix):
    """map.Rekvirent/map.Lager hold SGH_{sgh}; an unstated child resolves there."""
    sgh_only = expr.split(f"'_{prefix}_'")[1]
    assert "THEN 'SGH_' + " in sgh_only
    # ...and without a hospital there is nothing to resolve at all.
    assert "ELSE NULL" in expr
    assert f"'{prefix}_' + " not in expr.replace(f"'_{prefix}_' + ", "")


@pytest.mark.unit
def test_expression_builders_accept_qualified_columns():
    expr = sql_clean_code_lager(sgh="src.sgh", lgr="src.lgr")
    assert "CAST(src.sgh AS NVARCHAR(50))" in expr
    assert "CAST(src.lgr AS NVARCHAR(50))" in expr


# ---------------------------------------------------------------------------
# pre_stg_Vareudlevering_ils constants
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_vareudlevering_constants_come_from_the_shared_builders():
    assert LAGER_CLEAN_CODE_SQL == sql_clean_code_lager()
    assert REKVIRENT_CLEAN_CODE_SQL == sql_clean_code_rekvirent()


@pytest.mark.unit
def test_lagerbeholdning_assets_share_the_same_expression():
    """Hand-copied CASE expressions are what let the keys drift apart."""
    assert LAGERBEH_LAGER_SQL == sql_clean_code_lager("src.sgh", "src.lgr")
    assert AFD_LAGERBEH_LAGER_SQL == sql_clean_code_lager("src.sgh", "src.lgr")
    assert AFD_LAGERBEH_REKVIRENT_SQL == sql_clean_code_rekvirent("src.sgh", "src.rnr")


@pytest.mark.unit
def test_afdelinglagerbeholdning_rekvirent_key_targets_the_map():
    """It built RNR_{sgh}_{rnr} — the concept code, a form the map never holds."""
    assert "'SGH_' + " in AFD_LAGERBEH_REKVIRENT_SQL
    assert "'_RNR_' + " in AFD_LAGERBEH_REKVIRENT_SQL
    assert "'RNR_' + " not in AFD_LAGERBEH_REKVIRENT_SQL
    assert "'RNR__' + " not in AFD_LAGERBEH_REKVIRENT_SQL


# ---------------------------------------------------------------------------
# Key semantics, via a Python mirror of the shared expression
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Backfill migration + lineage documentation
# ---------------------------------------------------------------------------
