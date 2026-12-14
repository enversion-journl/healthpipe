# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the per-table MySupply DFM flow_start assets.

Validates that each MySupply DFM extract has its own dfm_*_flow_start asset,
and that each asset's DFMState row name matches the flow_start_key its
sibling archive config reads.
"""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.unit


@pytest.fixture(scope="module")
def flow_start_assets():
    from DSI.mssql.extract.mysupply_extract_configs import mysupply_flow_start_assets

    return mysupply_flow_start_assets


def test_flow_start_deps_on_staging_infra_dfm(flow_start_assets):
    """Like dfm_ifdb_flow_start, MySupply flow_start assets depend on the asset
    that creates meta.DFMState."""
    import dagster as dg

    assert flow_start_assets, "no MySupply flow_start assets found"
    for asset in flow_start_assets:
        dep_keys = {dep.asset_key for spec in asset.specs for dep in spec.deps}
        assert dg.AssetKey(["staging_infra_dfm"]) in dep_keys, asset.key


def test_extract_deps_on_matching_flow_start():
    """Each MySupply ext_<target> extract asset must depend on its sibling
    dfm_<target>_flow_start asset so flow_start runs first."""
    import dagster as dg
    from DSI.mssql.extract.mysupply_extract_configs import mysupply_dfm_extract_assets

    assert mysupply_dfm_extract_assets, "no MySupply extract assets found"
    for asset in mysupply_dfm_extract_assets:
        name = next(iter(asset.keys)).to_user_string()
        target = name.removeprefix("ext_")
        dep_keys = {dep.asset_key for spec in asset.specs for dep in spec.deps}
        assert dg.AssetKey([f"dfm_{target}_flow_start"]) in dep_keys, name


def test_flow_start_write_coordinate_matches_archive_read_coordinate():
    """Round-trip: the DFMState row name each flow_start asset writes to must
    equal the table half of its sibling archive config's flow_start_key.

    Grounds both sides to the same single source of truth — the convention
    function `mysupply_flow_start_dfm_table`. If a future refactor renames the
    convention (e.g. swaps "<arc>_flow_start" for "flow_start_<arc>"), this
    test catches the silent divergence because the archive configs hold the
    table name as a literal string, while the extract module routes through
    the convention function.
    """
    from DSI.mssql.archive.mysupply_archive_configs import (
        HEADER_ALLOWANCE_CHARGE_ARCHIVE_CONFIG,
        HEADER_ARCHIVE_CONFIG,
        LINE_ALLOWANCE_CHARGE_ARCHIVE_CONFIG,
        LINE_ARCHIVE_CONFIG,
        METADATA_ARCHIVE_CONFIG,
    )
    from DSI.mssql.extract.mysupply_extract_configs import (
        MYSUPPLY_DFM_EXTRACT_CONFIGS,
        mysupply_flow_start_dfm_table,
    )

    archive_by_target = {
        "mysupply_statistic_invoice_header": HEADER_ARCHIVE_CONFIG,
        "mysupply_metadata": METADATA_ARCHIVE_CONFIG,
        "mysupply_statistic_invoice_line": LINE_ARCHIVE_CONFIG,
        "mysupply_statistic_invoice_header_allowance_charge": HEADER_ALLOWANCE_CHARGE_ARCHIVE_CONFIG,
        "mysupply_statistic_invoice_line_allowance_charge": LINE_ALLOWANCE_CHARGE_ARCHIVE_CONFIG,
    }

    for cfg in MYSUPPLY_DFM_EXTRACT_CONFIGS:
        arc_target = cfg.target_table
        expected_dfm_table = mysupply_flow_start_dfm_table(cfg.target_table)
        archive_cfg = archive_by_target[arc_target]

        assert archive_cfg.flow_start_key == ("dfm", expected_dfm_table), (
            f"Round-trip mismatch for {arc_target}: extract module writes to "
            f"(dfm, {expected_dfm_table!r}) but archive reads "
            f"{archive_cfg.flow_start_key!r}. Rename one side without the "
            f"other and gap-closure silently breaks at runtime."
        )
