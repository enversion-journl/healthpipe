# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for KMD UdData DFM extract configs."""

import pytest
from DSI.connectors.factory import create_dfm_extraction_assets
from DSI.mssql.extract.kmd_uddata_extract_configs import KMD_EXTRACT_CONFIGS

pytestmark = pytest.mark.unit


def test_kmd_extract_configs_use_audit_delta_only():
    for cfg in KMD_EXTRACT_CONFIGS:
        assert "GREATEST([DW_Audit_Insert]" in cfg.delta_expression
        assert cfg.checkpoint_from is not None
        assert "issue" not in (cfg.description or "").lower()


def test_kmd_extract_assets_use_standard_factory_without_mysupply_deps():
    assets = create_dfm_extraction_assets(
        configs=KMD_EXTRACT_CONFIGS,
        source_resource_key="kmd_uddata_mssql",
        source_resource_type=object,
        source_system="KMD_UdData",
        group_name="kmd_uddata_archive",
        domain_tag="kmd_uddata",
    )
    assert len(assets) == len(KMD_EXTRACT_CONFIGS)
    for asset_def in assets:
        dep_keys = {str(dep) for dep in asset_def.dependency_keys}
        assert not any("mysupply" in dep.lower() for dep in dep_keys)
