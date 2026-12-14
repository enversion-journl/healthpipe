# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the EPJI LOCATION DFM extract config.

The hand-rolled extract asset was replaced with the shared DFM extract
factory (create_dfm_extraction_assets) — same pattern as IFDB. Dedup and
conflict-visibility for a duplicate EXTERNAL_ID moved to arc_epji_shakalike
(ArchiveMergeConfig.dedup_source_on_keys) — see test_epji_archive.py.
"""

import pytest
from DSI.oracle.epji_extract import (
    EPJI_LOCATION_EXTRACT_CONFIG,
    EXT_COLUMNS,
)

pytestmark = pytest.mark.unit


def test_config_columns_match_column_types_and_arc_schema():
    from DSI.oracle.epji_archive import EPJI_LOCATION_ARCHIVE_CONFIG

    cfg = EPJI_LOCATION_EXTRACT_CONFIG
    assert set(cfg.column_types) == set(EXT_COLUMNS)
    assert cfg.index_keys == EPJI_LOCATION_ARCHIVE_CONFIG.merge_keys


def test_snapshot_sql_aliases_are_quoted_lowercase_matching_ext_columns():
    # Unquoted Oracle aliases come back upper-cased in cursor.description;
    # `columns` (used for both DDL and dict lookups) must match exactly.
    sql = EPJI_LOCATION_EXTRACT_CONFIG.select_from_expr
    for col in EXT_COLUMNS:
        assert f'AS "{col}"' in sql
