# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Delta lower-bound resolution for pre_stg assets with several checkpoint owners.

A pre_stg asset that feeds several downstream owners (e.g. dim.Faktura,
dim.Fakturalinje, fct.Faktura, fct.Fakturalinje) drives its delta off the
MINIMUM of their checkpoints. A None checkpoint means that owner is missing data
entirely (first run or a deliberate reset), so it MUST force a full rebuild. The
bug this guards against: filtering None out and taking min() of the rest, which
silently ignores a reset owner and makes the delta path reprocess nothing new —
the reset owner's old rows are never rebuilt.
"""

import pytest
from core.dfm_manager import resolve_min_checkpoint

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("owner_checkpoints", "expected"),
    [
        # Only fct.Fakturalinje was reset; the other three are still populated.
        (["2026-01-01 00:00:00", "2026-01-02 00:00:00", "2026-01-03 00:00:00", None], None),
        ([None, None, None, None], None),
        ([], None),
        (
            [
                "2026-01-03 00:00:00",
                "2026-01-01 00:00:00",
                "2026-01-02 00:00:00",
                "2026-01-04 00:00:00",
            ],
            "2026-01-01 00:00:00",
        ),
    ],
)
def test_min_of_owners_and_none_forces_full_rebuild(owner_checkpoints, expected):
    assert resolve_min_checkpoint(owner_checkpoints) == expected
