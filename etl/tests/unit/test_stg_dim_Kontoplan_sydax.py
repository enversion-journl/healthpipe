# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The lookups stg_dim_Kontoplan_sydax must make through SydAX' own keys."""

import re
import sys
from unittest.mock import MagicMock

if "mssql_python" not in sys.modules:
    sys.modules["mssql_python"] = MagicMock()

import pytest
from DSA.SQL.staging.stg_dim_Kontoplan_sydax import STG_SQL

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("required", "forbidden"),
    [
        pytest.param(
            # Finanskonto.hk_RECID does not point at Hovedkonto.ref_RECID; the link's id
            # does. Only the link spells its column Hovedkontoid.
            [r"\[HovedkontoId\]\s*=\s*\w+\.(?-i:\[Hovedkontoid\])"],
            r"\bhk_RECID\b",
            id="hovedkonto-through-FinanskontoHovedkonto",
        ),
        pytest.param(
            [
                r"\[RECID\]\s*=\s*\w+\.\[os_RECID\]",
                r"\[max_OmkostningsstedId\]\s*=\s*\w+\.\[OmkostningsstedId\]",
            ],
            r"sydax_finanskonto_omkostningssted",
            id="path-leaf-is-the-accounts-own-omkostningssted",
        ),
    ],
)
def test_staging_joins_through_the_accounts_own_keys(required, forbidden):
    for pattern in required:
        assert re.search(pattern, STG_SQL, re.IGNORECASE), pattern
    assert not re.search(forbidden, STG_SQL, re.IGNORECASE), forbidden
