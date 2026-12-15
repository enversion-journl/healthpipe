# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DSA: build dim.DemoStation and fct.DemoReading from the archive.

The chain is ``arc.* -> stg.dim_* / stg.fct_* -> map.* -> dim.* / fct.*``. In a real
source, the assets go to ``etl/DSA/SQL/staging/``, ``map/``, ``dim/`` and ``fct/``.

- Staging forms the CleanCodes and holds exactly the columns of the target table.
- A map table gives each new CleanCode an entity key (``dw_ek``). It is insert-only.
- The dim and fct MERGE look up the keys in the map tables. A reading whose station is
  not in the map gets ``dw_ek_DemoStation = -1``, the unknown member.
"""

import dagster as dg
from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from DSA.SQL.common.type1_merge import build_type1_merge_sql
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

STATION_CLEAN_CODE = "'DEMOSTATION_' + UPPER(LTRIM(RTRIM(station_code)))"

STG_DIM_STATION_SQL = f"""
    SELECT
        {STATION_CLEAN_CODE} AS clean_code_DemoStation,
        CAST(UPPER(LTRIM(RTRIM(station_code))) AS NVARCHAR(8)) AS station_code,
        NULLIF(LTRIM(RTRIM(station_name)), '') AS station_name,
        elevation_m AS elevation_m,
        is_active AS active
    INTO [stg].[dim_DemoStation]
    FROM [arc].[demo_weather_station]
    WHERE NULLIF(LTRIM(RTRIM(station_code)), '') IS NOT NULL;
"""

STG_FCT_READING_SQL = f"""
    SELECT
        'DEMOREADING_' + CAST(reading_id AS NVARCHAR(20)) AS clean_code_DemoReading,
        CASE
            WHEN NULLIF(LTRIM(RTRIM(station_code)), '') IS NOT NULL THEN {STATION_CLEAN_CODE}
        END AS clean_code_DemoStation,
        reading_id AS bk_reading_id,
        temperature_c AS temperature_c,
        rainfall_mm AS rainfall_mm,
        measured_at AS dw_haendelsestidspunkt
    INTO [stg].[fct_DemoReading]
    FROM [arc].[demo_weather_reading];
"""

DIM_STATION_COLUMNS: tuple[str, ...] = (
    "clean_code_DemoStation",
    "station_code",
    "station_name",
    "elevation_m",
    "active",
)

FCT_READING_COLUMNS: tuple[str, ...] = (
    "dw_ek_DemoStation",
    "bk_reading_id",
    "temperature_c",
    "rainfall_mm",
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


DIM_STATION_MERGE_SQL = build_type1_merge_sql(
    target="[dim].[DemoStation]",
    source="""(
        SELECT m.dw_ek_DemoStation, s.*
        FROM [stg].[dim_DemoStation] s
        INNER JOIN [map].[DemoStation] m
            ON m.clean_code_DemoStation = s.clean_code_DemoStation
    )""",
    key_column="dw_ek_DemoStation",
    attribute_columns=DIM_STATION_COLUMNS,
    exact_compare_columns=frozenset({"clean_code_DemoStation", "station_code", "station_name"}),
)

FCT_READING_MERGE_SQL = build_type1_merge_sql(
    target="[fct].[DemoReading]",
    source="""(
        SELECT
            mr.dw_ek_DemoReading,
            COALESCE(ms.dw_ek_DemoStation, -1) AS dw_ek_DemoStation,
            s.bk_reading_id,
            s.temperature_c,
            s.rainfall_mm,
            s.dw_haendelsestidspunkt
        FROM [stg].[fct_DemoReading] s
        INNER JOIN [map].[DemoReading] mr
            ON mr.clean_code_DemoReading = s.clean_code_DemoReading
        LEFT JOIN [map].[DemoStation] ms
            ON ms.clean_code_DemoStation = s.clean_code_DemoStation
    )""",
    key_column="dw_ek_DemoReading",
    attribute_columns=FCT_READING_COLUMNS,
    exact_compare_columns=frozenset(),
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


_TAGS = {"domain": "demo_weather", "module": "datawarehouse"}


@dg.asset(
    group_name="demo_weather_staging",
    compute_kind="mssql",
    deps=["arc_demo_weather_station"],
    tags={**_TAGS, "layer": "stg_dim"},
    description="Stage the stations for dim.DemoStation, with the CleanCode",
)
def stg_dim_DemoStation(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context,
        mssql_target_staging,
        config,
        "stg",
        "dim_DemoStation",
        ["DROP TABLE IF EXISTS [stg].[dim_DemoStation];", STG_DIM_STATION_SQL],
    )


@dg.asset(
    group_name="demo_weather_map",
    compute_kind="mssql",
    deps=["stg_dim_DemoStation"],
    tags={**_TAGS, "layer": "maps"},
    description="Give new station CleanCodes a dw_ek_DemoStation (insert-only)",
)
def map_DemoStation(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context,
        mssql_target_staging,
        config,
        "map",
        "DemoStation",
        [_map_insert_sql("DemoStation", "dim_DemoStation")],
    )


@dg.asset(
    group_name="demo_weather_dimension",
    compute_kind="mssql",
    deps=["stg_dim_DemoStation", "map_DemoStation"],
    tags={**_TAGS, "layer": "dimensions", "scd": "type1"},
    description="MERGE dim.DemoStation (type 1) from stg.dim_DemoStation via map.DemoStation",
)
def dim_DemoStation(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context, mssql_target_staging, config, "dim", "DemoStation", [DIM_STATION_MERGE_SQL]
    )


@dg.asset(
    group_name="demo_weather_staging",
    compute_kind="mssql",
    deps=["arc_demo_weather_reading"],
    tags={**_TAGS, "layer": "stg_fct"},
    description="Stage the readings for fct.DemoReading, with the CleanCodes",
)
def stg_fct_DemoReading(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context,
        mssql_target_staging,
        config,
        "stg",
        "fct_DemoReading",
        ["DROP TABLE IF EXISTS [stg].[fct_DemoReading];", STG_FCT_READING_SQL],
    )


@dg.asset(
    group_name="demo_weather_map",
    compute_kind="mssql",
    deps=["stg_fct_DemoReading"],
    tags={**_TAGS, "layer": "maps"},
    description="Give new reading CleanCodes a dw_ek_DemoReading (insert-only)",
)
def map_DemoReading(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context,
        mssql_target_staging,
        config,
        "map",
        "DemoReading",
        [_map_insert_sql("DemoReading", "fct_DemoReading")],
    )


@dg.asset(
    group_name="demo_weather_fact",
    compute_kind="mssql",
    # A fact depends on the dimension and on the maps, so each key points to a dim row.
    deps=["stg_fct_DemoReading", "map_DemoReading", "map_DemoStation", "dim_DemoStation"],
    tags={**_TAGS, "layer": "facts"},
    description="MERGE fct.DemoReading from stg.fct_DemoReading via the map tables",
)
def fct_DemoReading(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource, config: RunModeConfig
) -> dg.MaterializeResult:
    return _run_step(
        context, mssql_target_staging, config, "fct", "DemoReading", [FCT_READING_MERGE_SQL]
    )


dsa_assets = [
    stg_dim_DemoStation,
    map_DemoStation,
    dim_DemoStation,
    stg_fct_DemoReading,
    map_DemoReading,
    fct_DemoReading,
]
