# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DSO: copy dim.DemoClinic and fct.DemoDonation from staging to DSO.

The sync runs on the DSO server and reads staging through the linked server. In a real
source, the configs go to ``etl/DSO/load/sync_configs.py`` and the assets to
``etl/DSO/load/sync_dim.py`` and ``sync_fct.py``.
"""

import dagster as dg
from core.resources import MSSQLResource
from DSO.load.sync_utils import SyncTableConfig, compare_row_counts, sync_table_via_linked_server

SYNC_CONFIGS = {
    "dim_DemoClinic": SyncTableConfig(
        schema="dim",
        table="DemoClinic",
        primary_key="dw_ek_DemoClinic",
        mode="watermark",
        watermark_column="dw_timestamp_update",
    ),
    "fct_DemoDonation": SyncTableConfig(
        schema="fct",
        table="DemoDonation",
        primary_key="dw_ek_DemoDonation",
        mode="watermark",
        watermark_column="dw_timestamp_update",
    ),
}

_DSO_DEPS = ["demo_clinic_dso_ddl", "dso_infra_linked_server"]


def _sync(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
    config: SyncTableConfig,
) -> dg.MaterializeResult:
    result = sync_table_via_linked_server(
        context,
        mssql_target_dso,
        config,
        mssql_source_staging=mssql_source_staging,
        validate_schemas=True,
    )
    counts = compare_row_counts(
        context,
        mssql_target_dso,
        config.schema,
        config.table,
        mssql_source_staging=mssql_source_staging,
        dso_count=result.get("dso_count"),
    )
    return dg.MaterializeResult(
        metadata={
            "rows_affected": result["rows_affected"],
            "sync_mode": result["mode"],
            "staging_count": counts["staging_count"],
            "dso_count": counts["dso_count"],
            "counts_match": counts["match"],
        }
    )


@dg.asset(
    name="dso_sync_dim_DemoClinic",
    group_name="demo_clinic_dso_sync",
    compute_kind="mssql",
    deps=["dim_DemoClinic", *_DSO_DEPS],
    tags={"domain": "demo_clinic", "layer": "dso_sync", "type": "dimension"},
    description="Sync dim.DemoClinic from staging to DSO",
)
def dso_sync_dim_DemoClinic(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _sync(context, mssql_target_dso, mssql_source_staging, SYNC_CONFIGS["dim_DemoClinic"])


@dg.asset(
    name="dso_sync_fct_DemoDonation",
    group_name="demo_clinic_dso_sync",
    compute_kind="mssql",
    deps=["fct_DemoDonation", "dso_sync_dim_DemoClinic", *_DSO_DEPS],
    tags={"domain": "demo_clinic", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.DemoDonation from staging to DSO",
)
def dso_sync_fct_DemoDonation(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _sync(context, mssql_target_dso, mssql_source_staging, SYNC_CONFIGS["fct_DemoDonation"])


dso_assets = [dso_sync_dim_DemoClinic, dso_sync_fct_DemoDonation]
