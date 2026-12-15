# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Dagster code location of the Demo Weather example.

It holds the Demo Weather assets and the platform infrastructure assets that they need:
the schemas, the migrations, the DFM tables and the linked server from DSO to staging.
Run it from the repository root with ``PYTHONPATH=etl:examples``, for example:

    dagster asset materialize -m demo_weather.definitions --select "*dso_sync_fct_DemoReading"
"""

from pathlib import Path

from dotenv import load_dotenv

# Like etl/definitions.py: the root .env overrides the shell.
load_dotenv(Path(__file__).resolve().parents[2] / ".env", override=True)

from typing import Any, cast

import dagster as dg
from core.resources import mssql_defs
from infrastructure.assets.dso_infrastructure import (
    dso_infra_meta,
    dso_infra_schemas,
    dso_migrations,
)
from infrastructure.assets.linked_server import dso_infra_linked_server
from infrastructure.assets.staging_infrastructure import (
    staging_infra_dfm,
    staging_infra_linked_server_user,
    staging_infra_schemas,
    staging_migrations,
)

from demo_weather.ddl_assets import demo_weather_dso_ddl, demo_weather_staging_ddl
from demo_weather.dsa import dsa_assets
from demo_weather.dsi import DemoWeatherMSSQLResource, archive_assets, extract_assets
from demo_weather.dso import dso_assets

platform_assets = [
    staging_infra_schemas,
    staging_migrations,
    staging_infra_dfm,
    staging_infra_linked_server_user,
    dso_infra_schemas,
    dso_migrations,
    dso_infra_meta,
    dso_infra_linked_server,
]

demo_weather_assets = [
    demo_weather_staging_ddl,
    demo_weather_dso_ddl,
    *extract_assets,
    *archive_assets,
    *dsa_assets,
    *dso_assets,
]

defs = dg.Definitions(
    assets=[*platform_assets, *demo_weather_assets],
    resources={
        **cast(dict[str, Any], mssql_defs().resources),
        "demo_weather_mssql": DemoWeatherMSSQLResource(),
    },
)
