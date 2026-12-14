# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Invariant tests for SYDAX_DFM_EXTRACT_CONFIGS."""

import sys
from unittest.mock import MagicMock

import pytest

pytestmark = pytest.mark.unit

# mssql_python is a native driver that is not installed in the test environment.
# Stub it before any DSI.mssql imports to avoid ModuleNotFoundError.
if "mssql_python" not in sys.modules:
    sys.modules["mssql_python"] = MagicMock()


from DSI.mssql.extract.sydax_extract_configs import SYDAX_DFM_EXTRACT_CONFIGS


def test_checkpoint_from_points_to_arc_for_delta_tables():
    # ext.* is source-prefix orphaned for sydax_kreditor (sydax.py is the live
    # ext writer under the suffix-style name) while arc.* keeps its clean name
    # — the checkpoint must point at the arc name, not the ext target_table.
    for cfg in SYDAX_DFM_EXTRACT_CONFIGS:
        if cfg.is_full_load:
            continue
        assert cfg.checkpoint_from is not None, cfg.target_table
        schema, table = cfg.checkpoint_from
        assert schema == "arc"
        assert table == cfg.target_table.removesuffix("_legacy_orphan")
