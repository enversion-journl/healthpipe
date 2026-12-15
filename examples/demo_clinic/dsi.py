# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DSI: extract the Demo Clinic source into ext, then archive it into arc.

In a real source, the extract configs go to ``etl/DSI/mssql/extract/`` and the
archive configs to ``etl/DSI/mssql/archive/``.

- ``dbo.clinic`` is a small reference table: a full load on each run.
- ``dbo.donation`` is a delta on ``changed_at``: the checkpoint is ``MAX(changed_at)``
  in ``arc.demo_clinic_donation``, and the extract reads only newer rows.
"""

import dagster as dg
from core.archive_merge import build_archive_metadata, execute_archive_merge
from core.dfm_config import ArchiveMergeConfig, RunModeConfig
from core.resources import MSSQLResource, _PymssqlSourceResource
from DSI.connectors.extract_config import DfmExtractConfig
from DSI.connectors.factory import create_dfm_extraction_assets


class DemoClinicMSSQLResource(_PymssqlSourceResource):
    """The Demo Clinic source database on the devcontainer SQL Server."""

    host: str = dg.EnvVar("MSSQL_TARGET_STAGING_HOST")
    port: int = dg.EnvVar.int("MSSQL_TARGET_STAGING_PORT")
    database: str = "demo_clinic"
    user: str = dg.EnvVar("MSSQL_TARGET_STAGING_USER")
    password: str = dg.EnvVar("MSSQL_TARGET_STAGING_PASSWORD")


EXTRACT_CONFIGS = [
    DfmExtractConfig(
        source_schema="dbo",
        source_table="clinic",
        target_table="demo_clinic_clinic",
        is_full_load=True,
        checkpoint_from=None,
        description="Demo Clinic clinics (full load).",
    ),
    DfmExtractConfig(
        source_schema="dbo",
        source_table="donation",
        target_table="demo_clinic_donation",
        delta_column="changed_at",
        checkpoint_type="datetime",
        checkpoint_from=("arc", "demo_clinic_donation"),
        description="Demo Clinic donations (delta on changed_at).",
    ),
]

extract_assets = create_dfm_extraction_assets(
    configs=EXTRACT_CONFIGS,
    source_resource_key="demo_clinic_mssql",
    source_resource_type=DemoClinicMSSQLResource,
    source_system="DemoClinic",
    group_name="demo_clinic_archive",
    domain_tag="demo_clinic",
    deps=["demo_clinic_staging_ddl"],
)

ARCHIVE_CONFIGS = [
    ArchiveMergeConfig(
        source_schema="ext",
        source_table="demo_clinic_clinic",
        target_schema="arc",
        target_table="demo_clinic_clinic",
        merge_keys=("clinic_code",),
        non_key_columns=("clinic_name", "donor_chairs", "is_active", "changed_at"),
        strategy="upsert",
        update_only_on_change=True,
        upstream_is_full_load=True,
    ),
    ArchiveMergeConfig(
        source_schema="ext",
        source_table="demo_clinic_donation",
        target_schema="arc",
        target_table="demo_clinic_donation",
        merge_keys=("donation_id",),
        non_key_columns=(
            "clinic_code",
            "donor_code",
            "donated_at",
            "volume_ml",
            "changed_at",
        ),
        # CONVERT style 121 gives the ISO form that the checkpoint validator accepts.
        checkpoint_query=(
            "SELECT CONVERT(NVARCHAR(50), MAX([changed_at]), 121) "
            "FROM [arc].[demo_clinic_donation]"
        ),
        strategy="upsert",
        update_only_on_change=True,
    ),
]


def _make_archive_asset(merge_config: ArchiveMergeConfig) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"arc_{merge_config.target_table}",
        group_name="demo_clinic_archive",
        compute_kind="mssql",
        deps=[dg.AssetKey([f"ext_{merge_config.source_table}"])],
        tags={"domain": "demo_clinic", "layer": "archive", "source": "demo_clinic"},
        description=f"UPSERT ext.{merge_config.source_table} → arc.{merge_config.target_table}.",
    )
    def _arc_asset(
        context: dg.AssetExecutionContext,
        mssql_target_staging: MSSQLResource,
        config: RunModeConfig,
    ) -> dg.MaterializeResult:
        result = execute_archive_merge(context, mssql_target_staging, merge_config, config)
        return dg.MaterializeResult(
            metadata=build_archive_metadata(
                result,
                config,
                source_table=f"ext.{merge_config.source_table}",
                target_table=f"arc.{merge_config.target_table}",
            )
        )

    return _arc_asset


archive_assets = [_make_archive_asset(c) for c in ARCHIVE_CONFIGS]
