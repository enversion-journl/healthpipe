# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for ref.RekvirentUndtagelse CleanCode + rebuild SQL contracts."""

import pytest
from DSA.SQL.ref.rekvirent_undtagelse import ref_RekvirentUndtagelse
from DSA.SQL.ref.rekvirent_undtagelse_sql import CLEAN_CODE_EXPR, REBUILD_SQL


@pytest.mark.unit
def test_rebuild_sql_uses_raw_rnr():
    assert "'SGH_' + sgh_n + '_RNR_' + rnr_n" in CLEAN_CODE_EXPR
    assert "REPLICATE" not in CLEAN_CODE_EXPR
    assert "RIGHT(" not in REBUILD_SQL
    # Trim-only, like every other derivation of this key: de-spacing or
    # case-folding would build a key map.Rekvirent cannot hold.
    assert "REPLACE(" not in REBUILD_SQL
    assert "UPPER(" not in REBUILD_SQL
    assert "COALESCE(r.navn, u.navn)" in REBUILD_SQL
    assert "[arc].[ils_rekvundtagne]" in REBUILD_SQL
    assert "[map].[Rekvirent]" in REBUILD_SQL


@pytest.mark.unit
def test_asset_wiring():
    spec = ref_RekvirentUndtagelse.get_asset_spec()
    assert spec.group_name == "erp_ref"
    dep_keys = {k.to_user_string() for k in ref_RekvirentUndtagelse.dependency_keys}
    assert "arc_ils_rekvundtagne" in dep_keys
    assert "arc_ils_rekv" in dep_keys
    assert "map_Rekvirent" in dep_keys
