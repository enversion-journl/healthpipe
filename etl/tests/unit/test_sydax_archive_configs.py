# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the SydAX ArchiveMergeConfig instances."""

import sys
from unittest.mock import MagicMock

# mssql_python is a native driver that is not installed in the test environment.
# Stub it before any DSI.mssql imports to avoid ModuleNotFoundError.
if "mssql_python" not in sys.modules:
    sys.modules["mssql_python"] = MagicMock()

import pytest
from core.dfm_config import ArchiveMergeConfig
from DSI.mssql.archive import sydax_archive_configs

pytestmark = pytest.mark.unit

ALL_CONFIGS = [v for v in vars(sydax_archive_configs).values() if isinstance(v, ArchiveMergeConfig)]


def test_configs_found():
    assert ALL_CONFIGS, "no ArchiveMergeConfig found in sydax_archive_configs"


def test_archive_source_matches_extract_target():
    """Every arc config must read the ext table a DFM extract config writes.

    This is the cross-config contract the retired MERGE-SQL snapshots pinned:
    a rename on one side silently produces an empty (or failing) MERGE at
    runtime.
    """
    from DSI.mssql.extract.sydax_extract_configs import SYDAX_DFM_EXTRACT_CONFIGS

    extract_targets = {cfg.target_table for cfg in SYDAX_DFM_EXTRACT_CONFIGS}
    for cfg in ALL_CONFIGS:
        assert cfg.source_table in extract_targets, (
            f"arc.{cfg.target_table} reads ext.{cfg.source_table}, but no SydAX "
            f"extract config targets that table"
        )


def test_all_upsert_with_kildesystem_first():
    for cfg in ALL_CONFIGS:
        assert cfg.strategy == "upsert", cfg.target_table
        assert cfg.merge_keys[0] == "Kildesystem", cfg.target_table
        assert len(cfg.merge_keys) >= 2, cfg.target_table


def test_delete_detection_only_on_full_loads():
    # A delta extract holds only the changed rows, so NOT MATCHED BY SOURCE would
    # soft-delete every unchanged one.
    for cfg in ALL_CONFIGS:
        if cfg.detect_deletes:
            assert cfg.upstream_is_full_load, cfg.target_table
        assert cfg.source_delete_column is None, cfg.target_table


def test_fast_load_opt_in_is_only_on_delta_extracted_tables():
    """The empty-target INSERT...SELECT fast path is opted in only for delta-extracted
    tables, whose merge_keys equal the arc PK. Bucket A full loads use the plain MERGE."""
    assert any(cfg.enable_bulk_insert_on_first_load for cfg in ALL_CONFIGS)
    for cfg in ALL_CONFIGS:
        if cfg.enable_bulk_insert_on_first_load:
            assert not cfg.upstream_is_full_load, cfg.target_table


def test_checkpoint_strategy_per_bucket():
    """Every SydAX arc table is either a full load or flow_start-driven, so none
    carries a per-table checkpoint_query (flow_start owns advancement)."""
    for cfg in ALL_CONFIGS:
        assert cfg.checkpoint_query is None, cfg.target_table
        # Exactly one of: full load (Bucket A) or flow_start (Buckets B+C).
        has_full = cfg.upstream_is_full_load
        has_flow = cfg.flow_start_key is not None
        assert has_full ^ has_flow, cfg.target_table
        if has_flow:
            assert cfg.flow_start_key == ("dfm", f"{cfg.target_table}_flow_start")
