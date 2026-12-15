# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the Demo Weather example in examples/demo_weather.

The example must load as a Dagster code location, and its DDL, DSA SQL and lineage YAML
must name the same columns.
"""

import re
import sys
from pathlib import Path

import dagster as dg
import pytest
import yaml

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
EXAMPLE = ROOT / "examples" / "demo_weather"
sys.path.insert(0, str(EXAMPLE.parent))

from demo_weather import dsa  # noqa: E402
from demo_weather.definitions import defs  # noqa: E402

AUDIT = ["dw_timestamp_insert", "dw_timestamp_update"]


def _ddl_columns(table: str) -> list[str]:
    ddl = (EXAMPLE / "ddl" / "03_dim_fct.sql").read_text(encoding="utf-8")
    schema, name = table.split(".")
    body = re.search(rf"CREATE TABLE \[{schema}\]\.\[{name}\] \((.*?)\n    \);", ddl, re.S)
    assert body, f"CREATE TABLE {table} not found"
    return re.findall(r"^\s+\[(\w+)\]", body.group(1), re.M)


def _lineage_columns(file_name: str) -> list[str]:
    data = yaml.safe_load((EXAMPLE / "data_lineage" / file_name).read_text(encoding="utf-8"))
    return list(data["dso_lineage"]["Columns"])


def _staged_columns(sql: str) -> list[str]:
    select = sql.split("INTO [stg]")[0].split("SELECT", 1)[1]
    return re.findall(r"\bAS (\w+),?\s*$", select, re.M)


def test_definitions_load_every_layer():
    keys = {key.to_user_string() for key in defs.resolve_asset_graph().get_all_asset_keys()}
    assert {
        "ext_demo_weather_station",
        "ext_demo_weather_reading",
        "arc_demo_weather_station",
        "arc_demo_weather_reading",
        "stg_dim_DemoStation",
        "map_DemoStation",
        "dim_DemoStation",
        "stg_fct_DemoReading",
        "map_DemoReading",
        "fct_DemoReading",
        "dso_sync_dim_DemoStation",
        "dso_sync_fct_DemoReading",
    } <= keys


def test_last_asset_depends_on_the_whole_chain():
    graph = defs.resolve_asset_graph()
    upstream = graph.upstream_key_iterator(dg.AssetKey("dso_sync_fct_DemoReading"))
    names = {key.to_user_string() for key in upstream}
    assert {"dso_sync_dim_DemoStation", "fct_DemoReading", "map_DemoStation"} <= names


def test_dim_station_columns_match():
    assert _staged_columns(dsa.STG_DIM_STATION_SQL) == list(dsa.DIM_STATION_COLUMNS)
    expected = ["dw_ek_DemoStation", *dsa.DIM_STATION_COLUMNS]
    assert _ddl_columns("dim.DemoStation") == [*expected, *AUDIT]
    assert _lineage_columns("dim_DemoStation.yml") == expected


def test_fct_reading_columns_match():
    staged = _staged_columns(dsa.STG_FCT_READING_SQL)
    assert staged[:2] == ["clean_code_DemoReading", "clean_code_DemoStation"]
    assert staged[2:] == list(dsa.FCT_READING_COLUMNS[1:])
    expected = ["dw_ek_DemoReading", *dsa.FCT_READING_COLUMNS]
    assert _ddl_columns("fct.DemoReading") == [*expected, *AUDIT]
    assert _lineage_columns("fct_DemoReading.yml") == expected


def test_unknown_station_gets_minus_one():
    assert "COALESCE(ms.dw_ek_DemoStation, -1)" in dsa.FCT_READING_MERGE_SQL
    ddl = (EXAMPLE / "ddl" / "03_dim_fct.sql").read_text(encoding="utf-8")
    assert "VALUES (-1, N'UNKNOWN', N'Unknown')" in ddl
