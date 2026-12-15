# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DSA: build dim.DemoClinic and fct.DemoDonation from the archive.

The chain is ``arc.* -> stg.dim_* / stg.fct_* -> map.* -> dim.* / fct.*``. In a real
source, the assets go to ``etl/DSA/SQL/staging/``, ``map/``, ``dim/`` and ``fct/``.

- Staging forms the CleanCodes and holds exactly the columns of the target table.
- A map table gives each new CleanCode an entity key (``dw_ek``). It is insert-only.
- The dim and fct MERGE look up the keys in the map tables. A donation whose clinic is
  not in the map gets ``dw_ek_DemoClinic = -1``, the unknown member.
"""

import dagster as dg
from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from DSA.SQL.common.type1_merge import build_type1_merge_sql
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

CLINIC_CLEAN_CODE = "'DEMOCLINIC_' + UPPER(LTRIM(RTRIM(clinic_code)))"

STG_DIM_CLINIC_SQL = f"""
    SELECT
        {CLINIC_CLEAN_CODE} AS clean_code_DemoClinic,
        CAST(UPPER(LTRIM(RTRIM(clinic_code))) AS NVARCHAR(8)) AS clinic_code,
        NULLIF(LTRIM(RTRIM(clinic_name)), '') AS clinic_name,
        donor_chairs AS donor_chairs,
        is_active AS active
    INTO [stg].[dim_DemoClinic]
    FROM [arc].[demo_clinic_clinic]
    WHERE NULLIF(LTRIM(RTRIM(clinic_code)), '') IS NOT NULL;
"""

STG_FCT_DONATION_SQL = f"""
    SELECT
        'DEMODONATION_' + CAST(donation_id AS NVARCHAR(20)) AS clean_code_DemoDonation,
        CASE
            WHEN NULLIF(LTRIM(RTRIM(clinic_code)), '') IS NOT NULL THEN {CLINIC_CLEAN_CODE}
        END AS clean_code_DemoClinic,
        donation_id AS bk_donation_id,
        CAST(UPPER(LTRIM(RTRIM(donor_code))) AS NVARCHAR(8)) AS donor_code,
        volume_ml AS volume_ml,
        donated_at AS dw_haendelsestidspunkt
    INTO [stg].[fct_DemoDonation]
    FROM [arc].[demo_clinic_donation];
"""

DIM_CLINIC_COLUMNS: tuple[str, ...] = (
    "clean_code_DemoClinic",
    "clinic_code",
    "clinic_name",
    "donor_chairs",
    "active",
)

FCT_DONATION_COLUMNS: tuple[str, ...] = (
    "dw_ek_DemoClinic",
    "bk_donation_id",
    "donor_code",
    "volume_ml",
    "dw_haendelsestidspunkt",
)


def _map_insert_sql(entity: str, stg_table: str) -> str:
    return f"""
    INSERT INTO [map].[{entity}] (clean_code_{entity}, dw_timestamp_insert, dw_timestamp_update)
    SELECT DISTINCT
        source.clean_code_{entity},
        {WRITE_TIMESTAMP_UTC},
        {WRITE_TIMESTAMP_UTC}
    FROM [stg].[{stg_table}] source
    WHERE source.clean_code_{entity} IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM [map].[{entity}] m
          WHERE m.clean_code_{entity} = source.clean_code_{entity}
      );
"""


DIM_CLINIC_MERGE_SQL = build_type1_merge_sql(
    target="[dim].[DemoClinic]",
    source="""(
        SELECT m.dw_ek_DemoClinic, s.*
        FROM [stg].[dim_DemoClinic] s
        INNER JOIN [map].[DemoClinic] m
            ON m.clean_code_DemoClinic = s.clean_code_DemoClinic
    )""",
    key_column="dw_ek_DemoClinic",
    attribute_columns=DIM_CLINIC_COLUMNS,
    exact_compare_columns=frozenset({"clean_code_DemoClinic", "clinic_code", "clinic_name"}),
)

FCT_DONATION_MERGE_SQL = build_type1_merge_sql(
    target="[fct].[DemoDonation]",
    source="""(
        SELECT
            md.dw_ek_DemoDonation,
            COALESCE(mc.dw_ek_DemoClinic, -1) AS dw_ek_DemoClinic,
            s.bk_donation_id,
            s.donor_code,
            s.volume_ml,
            s.dw_haendelsestidspunkt
        FROM [stg].[fct_DemoDonation] s
        INNER JOIN [map].[DemoDonation] md
            ON md.clean_code_DemoDonation = s.clean_code_DemoDonation
        LEFT JOIN [map].[DemoClinic] mc
            ON mc.clean_code_DemoClinic = s.clean_code_DemoClinic
    )""",
    key_column="dw_ek_DemoDonation",
    attribute_columns=FCT_DONATION_COLUMNS,
    exact_compare_columns=frozenset({"donor_code"}),
)


def _run_step(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    config: RunModeConfig,
    schema: str,
    table: str,
    statements: list[str],
) -> dg.MaterializeResult:
    """Run the statements in one DFM run and report the rows of the last statement."""
    dfm = DfmManager(mssql, context)
    run_ctx = dfm.start_dfm_run(schema, table, dagster_run_id=context.run_id, mode=config.mode)
    try:
        with mssql.get_connection() as conn:
            cursor = conn.cursor()
            try:
                for statement in statements:
                    cursor.execute(statement)
                rows_affected = cursor.rowcount
                conn.commit()
                cursor.execute(f"SELECT COUNT(*) FROM [{schema}].[{table}]")
                total = cursor.fetchone()[0]
            finally:
                cursor.close()
        context.log.info(f"{schema}.{table}: {rows_affected} rows affected, {total} rows in total")
        dfm.complete_dfm_run(run_ctx.log_id, rows_affected=rows_affected)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise
    return dg.MaterializeResult(
        metadata={"table": f"{schema}.{table}", "rows_affected": rows_affected, "total": total}
    )


_TAGS = {"domain": "demo_clinic", "module": "datawarehouse"}


@dg.asset(
    group_name="demo_clinic_staging",
    compute_kind="mssql",
    deps=["arc_demo_clinic_clinic"],
    tags={**_TAGS, "layer": "stg_dim"},
    description="Stage the clinics for dim.DemoClinic, with the CleanCode",
)
def stg_dim_DemoClinic(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context,
        mssql_target_staging,
        config,
        "stg",
        "dim_DemoClinic",
        ["DROP TABLE IF EXISTS [stg].[dim_DemoClinic];", STG_DIM_CLINIC_SQL],
    )


@dg.asset(
    group_name="demo_clinic_map",
    compute_kind="mssql",
    deps=["stg_dim_DemoClinic"],
    tags={**_TAGS, "layer": "maps"},
    description="Give new clinic CleanCodes a dw_ek_DemoClinic (insert-only)",
)
def map_DemoClinic(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context,
        mssql_target_staging,
        config,
        "map",
        "DemoClinic",
        [_map_insert_sql("DemoClinic", "dim_DemoClinic")],
    )


@dg.asset(
    group_name="demo_clinic_dimension",
    compute_kind="mssql",
    deps=["stg_dim_DemoClinic", "map_DemoClinic"],
    tags={**_TAGS, "layer": "dimensions", "scd": "type1"},
    description="MERGE dim.DemoClinic (type 1) from stg.dim_DemoClinic via map.DemoClinic",
)
def dim_DemoClinic(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context, mssql_target_staging, config, "dim", "DemoClinic", [DIM_CLINIC_MERGE_SQL]
    )


@dg.asset(
    group_name="demo_clinic_staging",
    compute_kind="mssql",
    deps=["arc_demo_clinic_donation"],
    tags={**_TAGS, "layer": "stg_fct"},
    description="Stage the donations for fct.DemoDonation, with the CleanCodes",
)
def stg_fct_DemoDonation(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context,
        mssql_target_staging,
        config,
        "stg",
        "fct_DemoDonation",
        ["DROP TABLE IF EXISTS [stg].[fct_DemoDonation];", STG_FCT_DONATION_SQL],
    )


@dg.asset(
    group_name="demo_clinic_map",
    compute_kind="mssql",
    deps=["stg_fct_DemoDonation"],
    tags={**_TAGS, "layer": "maps"},
    description="Give new donation CleanCodes a dw_ek_DemoDonation (insert-only)",
)
def map_DemoDonation(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context,
        mssql_target_staging,
        config,
        "map",
        "DemoDonation",
        [_map_insert_sql("DemoDonation", "fct_DemoDonation")],
    )


@dg.asset(
    group_name="demo_clinic_fact",
    compute_kind="mssql",
    # A fact depends on the dimension and on the maps, so each key points to a dim row.
    deps=["stg_fct_DemoDonation", "map_DemoDonation", "map_DemoClinic", "dim_DemoClinic"],
    tags={**_TAGS, "layer": "facts"},
    description="MERGE fct.DemoDonation from stg.fct_DemoDonation via the map tables",
)
def fct_DemoDonation(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context, mssql_target_staging, config, "fct", "DemoDonation", [FCT_DONATION_MERGE_SQL]
    )


dsa_assets = [
    stg_dim_DemoClinic,
    map_DemoClinic,
    dim_DemoClinic,
    stg_fct_DemoDonation,
    map_DemoDonation,
    fct_DemoDonation,
]
