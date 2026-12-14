# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
DSO Fact Sync Assets

Syncs ERP fct tables from staging (DSI/DSA) to DSO (reporting) database.
"""

import dagster as dg
from core.resources import MSSQLResource
from DSO.load.sync_configs import ERP_FCT_CONFIGS
from DSO.load.sync_utils import (
    SYNC_ENGINE_LINKED_SERVER,
    compare_row_counts,
    sync_table_via_linked_server,
)


def _materialize_sync_result(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
    config_key: str,
    config_group: dict,
) -> dg.MaterializeResult:
    """Run one table sync and return standardized metadata."""
    config = config_group[config_key]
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

    sync_engine = result.get("sync_engine", SYNC_ENGINE_LINKED_SERVER)
    metadata = {
        "rows_affected": result["rows_affected"],
        "sync_mode": result["mode"],
        "sync_engine": sync_engine,
        "sync_duration_seconds": result.get("sync_duration_seconds", 0.0),
        "rows_per_second": result.get("rows_per_second", 0.0),
        "staging_count": counts["staging_count"],
        "dso_count": counts["dso_count"],
        "counts_match": counts["match"],
    }
    return dg.MaterializeResult(metadata=metadata)


@dg.asset(
    name="dso_sync_fct_faktura",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Faktura",
        "fct_apply_faktura_postering_relations",
        "dso_sync_dim_kreditor",
        "dso_sync_dim_kontoplan",
        "dso_sync_dim_faktura",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Faktura from staging to DSO database",
)
def dso_sync_fct_faktura(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context, mssql_target_dso, mssql_source_staging, "fct_Faktura", ERP_FCT_CONFIGS
    )


@dg.asset(
    name="dso_sync_fct_fakturalinje",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Fakturalinje",
        "fct_apply_fakturalinje_unspsc",
        "dso_sync_dim_kreditor",
        "dso_sync_dim_leverandoervare",
        "dso_sync_dim_faktura",
        "dso_sync_dim_fakturalinje",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Fakturalinje from staging to DSO database",
)
def dso_sync_fct_fakturalinje(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context,
        mssql_target_dso,
        mssql_source_staging,
        "fct_Fakturalinje",
        ERP_FCT_CONFIGS,
    )


@dg.asset(
    name="dso_sync_fct_postering",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Postering",
        # fct_Postering, the faktura bridge and apply-pass now all run in
        # erp_daily_dfm_job upstream of this sync — dw_ek_Faktura is fresh (#28687).
        "fct_apply_faktura_postering_relations",
        "dso_sync_dim_kreditor",
        "dso_sync_dim_kontoplan",
        "dso_sync_dim_postering",
        "dso_sync_dim_finanskladdelinje",
        "dso_sync_dim_okosted",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Postering from staging to DSO database",
)
def dso_sync_fct_postering(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context, mssql_target_dso, mssql_source_staging, "fct_Postering", ERP_FCT_CONFIGS
    )


@dg.asset(
    name="dso_sync_fct_finanskladdelinje",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Finanskladdelinje",
        "dso_sync_dim_finanskladdelinje",
        "dso_sync_dim_finanskladde",
        "dso_sync_dim_kontoplan",
        "dso_sync_dim_okosted",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Finanskladdelinje from staging to DSO database",
)
def dso_sync_fct_finanskladdelinje(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context,
        mssql_target_dso,
        mssql_source_staging,
        "fct_Finanskladdelinje",
        ERP_FCT_CONFIGS,
    )


@dg.asset(
    name="dso_sync_fct_budget",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Budget",
        "dso_sync_dim_budget_egenskaber",
        "dso_sync_dim_kontoplan",
        "dso_sync_dim_okosted",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Budget from staging to DSO database",
)
def dso_sync_fct_budget(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context, mssql_target_dso, mssql_source_staging, "fct_Budget", ERP_FCT_CONFIGS
    )


@dg.asset(
    name="dso_sync_fct_vareudlevering",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Vareudlevering",
        "dso_sync_dim_vareudlevering",
        "dso_sync_dim_lager",
        "dso_sync_dim_rekvirent",
        "dso_sync_dim_leverandoervare",
        "dso_sync_dim_ilsbruger",
        "dso_sync_dim_ilsleverandoer",
    ],
    tags={
        "domain": "erp",
        "layer": "dso_sync",
        "type": "fact",
    },
    description="Sync fct.Vareudlevering from staging to DSO database",
)
def dso_sync_fct_vareudlevering(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context,
        mssql_target_dso,
        mssql_source_staging,
        "fct_Vareudlevering",
        ERP_FCT_CONFIGS,
    )


@dg.asset(
    name="dso_sync_fct_ordre",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Ordre",
        "dso_sync_dim_ordre",
        "dso_sync_dim_lager",
        "dso_sync_dim_ilsleverandoer",
        "dso_sync_dim_ilsbruger",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Ordre from staging to DSO database",
)
def dso_sync_fct_ordre(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context, mssql_target_dso, mssql_source_staging, "fct_Ordre", ERP_FCT_CONFIGS
    )


@dg.asset(
    name="dso_sync_fct_ordrelinje",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Ordrelinje",
        "dso_sync_dim_ordre",
        "dso_sync_dim_ilsvare",
        "dso_sync_dim_lager",
        "dso_sync_dim_rekvirent",
        "dso_sync_dim_leverandoervare",
        "dso_sync_dim_aftale",
        "dso_sync_dim_ilsleverandoer",
        "dso_sync_dim_ilsbruger",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Ordrelinje from staging to DSO database",
)
def dso_sync_fct_ordrelinje(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context, mssql_target_dso, mssql_source_staging, "fct_Ordrelinje", ERP_FCT_CONFIGS
    )


@dg.asset(
    name="dso_sync_fct_indkoeb",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Indkoeb",
        "dso_sync_dim_ilsvare",
        "dso_sync_dim_lager",
        "dso_sync_dim_rekvirent",
        "dso_sync_dim_ilsleverandoer",
        "dso_sync_dim_aftale",
        "dso_sync_dim_ordre",
        "dso_sync_dim_ilsbruger",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Indkoeb from staging to DSO database",
)
def dso_sync_fct_indkoeb(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context, mssql_target_dso, mssql_source_staging, "fct_Indkoeb", ERP_FCT_CONFIGS
    )


@dg.asset(
    name="dso_sync_fct_varemodtagelse",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_Varemodtagelse",
        "dso_sync_dim_varemodtagelse",
        "dso_sync_fct_ordrelinje",
        "dso_sync_dim_lager",
        "dso_sync_dim_ordre",
        "dso_sync_dim_ilsleverandoer",
        "dso_sync_dim_ilsvare",
        "dso_sync_dim_leverandoervare",
        "dso_sync_dim_ilsbruger",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Varemodtagelse from staging to DSO database",
)
def dso_sync_fct_varemodtagelse(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context, mssql_target_dso, mssql_source_staging, "fct_Varemodtagelse", ERP_FCT_CONFIGS
    )


@dg.asset(
    name="dso_sync_fct_AftaleVarePris",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=[
        "fct_AftaleVarePris",
        "dso_sync_dim_aftale",
        "dso_sync_dim_leverandoervare",
        "dso_sync_dim_ilsvare",
        "dso_sync_dim_ilsleverandoer",
    ],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.AftaleVarePris from staging to DSO database",
)
def dso_sync_fct_AftaleVarePris(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context,
        mssql_target_dso,
        mssql_source_staging,
        "fct_AftaleVarePris",
        ERP_FCT_CONFIGS,
    )


@dg.asset(
    name="dso_sync_fct_Lagerbeholdning",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=["fct_Lagerbeholdning"],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.Lagerbeholdning from staging to DSO database",
)
def dso_sync_fct_Lagerbeholdning(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context,
        mssql_target_dso,
        mssql_source_staging,
        "fct_Lagerbeholdning",
        ERP_FCT_CONFIGS,
    )


@dg.asset(
    name="dso_sync_fct_AfdelingLagerbeholdning",
    group_name="erp_dso_sync",
    compute_kind="mssql",
    deps=["fct_AfdelingLagerbeholdning"],
    tags={"domain": "erp", "layer": "dso_sync", "type": "fact"},
    description="Sync fct.AfdelingLagerbeholdning from staging to DSO database",
)
def dso_sync_fct_AfdelingLagerbeholdning(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _materialize_sync_result(
        context,
        mssql_target_dso,
        mssql_source_staging,
        "fct_AfdelingLagerbeholdning",
        ERP_FCT_CONFIGS,
    )


all_dso_sync_fct_assets = [
    dso_sync_fct_faktura,
    dso_sync_fct_fakturalinje,
    dso_sync_fct_postering,
    dso_sync_fct_finanskladdelinje,
    dso_sync_fct_budget,
    dso_sync_fct_ordre,
    dso_sync_fct_ordrelinje,
    dso_sync_fct_indkoeb,
    dso_sync_fct_varemodtagelse,
    dso_sync_fct_vareudlevering,
    dso_sync_fct_AftaleVarePris,
    dso_sync_fct_Lagerbeholdning,
    dso_sync_fct_AfdelingLagerbeholdning,
]
