# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DDL assets: create the Demo Weather tables in staging and in DSO.

In a real source, the SQL files go to ``etl/infrastructure/ddl/`` and these assets are
``staging_infra_<domain>`` and ``dso_infra_<domain>`` in
``etl/infrastructure/assets/``.
"""

from pathlib import Path

import dagster as dg
from core.resources import MSSQLResource
from infrastructure.utils.ddl_loader import execute_sql

DDL_DIR = Path(__file__).with_name("ddl")
STAGING_FILES = ("01_arc.sql", "02_maps.sql", "03_dim_fct.sql")
DSO_FILES = ("03_dim_fct.sql",)


def _run_files(
    context: dg.AssetExecutionContext, mssql: MSSQLResource, files: tuple[str, ...]
) -> dg.MaterializeResult:
    for name in files:
        execute_sql(mssql, (DDL_DIR / name).read_text(encoding="utf-8"), context, description=name)
    return dg.MaterializeResult(metadata={"files_executed": list(files)})


@dg.asset(
    name="demo_weather_staging_ddl",
    group_name="demo_weather_infrastructure",
    compute_kind="mssql",
    deps=["staging_infra_schemas", "staging_infra_dfm"],
    tags={"layer": "staging", "type": "infrastructure", "source": "demo_weather"},
    description="Create arc.demo_weather_*, map.Demo*, dim.DemoStation and fct.DemoReading",
)
def demo_weather_staging_ddl(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _run_files(context, mssql_target_staging, STAGING_FILES)


@dg.asset(
    name="demo_weather_dso_ddl",
    group_name="demo_weather_infrastructure",
    compute_kind="mssql",
    deps=["dso_infra_schemas", "dso_infra_meta"],
    tags={"layer": "dso", "type": "infrastructure", "source": "demo_weather"},
    description="Create dim.DemoStation and fct.DemoReading in DSO",
)
def demo_weather_dso_ddl(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
) -> dg.MaterializeResult:
    return _run_files(context, mssql_target_dso, DSO_FILES)
