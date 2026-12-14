# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Contract tests for stg_bridge_AftaleLager.

Critical properties: (1) the sgh-split fragment matches the reference-view
rule verbatim (spec Section B) — 2 tegn sygehus ved praefiks '55', ellers 4;
(2) dedup is on newest sysdato/prrowid DESC per (lnr, aftale, sgh), and the
PARTITION BY uses the TRIMMED keys (not raw) so dedup boundaries match the
stored, trimmed key boundaries — two rows differing only in whitespace must
not both win rn=1 and collide on the applier's unique temp index; (3)
clean_code_Lager uses the CANONICAL map.Lager key format — the
'SGH_{sgh}_LGR_{lgr}' composite that DSA/CodeSystem/lager/lager.py's
build_lager_hierarchy() builds and stg_dim_Lager.py passes through
unchanged as clean_code_Lager — NOT pre_stg_Vareudlevering_ils's bare
'LGR_' + RIGHT('0000' + ..., 4) format (that branch is dead code / a
different, incompatible key space). lager.py's own normalization
(_safe_strip) is str(value).strip() only — no UPPER, no zero-padding — so
the composite here must not invent either.
"""

import pytest

pytestmark = pytest.mark.unit

from DSA.SQL.staging.stg_bridge_AftaleLager import _build_staging_sql


def test_stg_bridge_aftalelager_clean_code_lager_uses_canonical_codesystem_composite():
    sql = _build_staging_sql()
    assert "'SGH_' + " in sql
    assert "'_LGR_' + " in sql
    assert (
        "'SGH_' + sygehus + '_LGR_' + lager" in sql
    ), "must build the SGH_{sgh}_LGR_{lgr} composite"
    # The old bare-LGR_ + zero-padded format (pre_stg_Vareudlevering_ils's
    # dead-code branch) must be gone — it resolves to the wrong key space.
    assert "'LGR_' + RIGHT('0000'" not in sql
    assert "RIGHT('0000'" not in sql, "codesystem's _safe_strip does not zero-pad"
    assert "UPPER(LTRIM(RTRIM(lager)))" not in sql, "codesystem's _safe_strip does not UPPER"
