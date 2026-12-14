# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""No two DSO sync configs may write the same target table."""

import pytest
from DSO.load.sync_configs import ALL_SYNC_CONFIGS

pytestmark = pytest.mark.unit


def test_no_target_table_is_synced_twice():
    assert ALL_SYNC_CONFIGS, "no sync configs found"
    targets: dict[tuple[str, str], list[str]] = {}
    for key, config in ALL_SYNC_CONFIGS.items():
        targets.setdefault((config.schema, config.table), []).append(key)
    doubles = {target: keys for target, keys in targets.items() if len(keys) > 1}
    assert not doubles, f"target tables synced by more than one config: {doubles}"
