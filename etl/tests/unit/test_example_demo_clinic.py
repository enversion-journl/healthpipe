# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the Demo Clinic example in examples/demo_clinic.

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
EXAMPLE = ROOT / "examples" / "demo_clinic"
sys.path.insert(0, str(EXAMPLE.parent))

from demo_clinic import dsa  # noqa: E402
from demo_clinic.definitions import defs  # noqa: E402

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
        "ext_demo_clinic_clinic",
        "ext_demo_clinic_donation",
        "arc_demo_clinic_clinic",
        "arc_demo_clinic_donation",
        "stg_dim_DemoClinic",
        "map_DemoClinic",
        "dim_DemoClinic",
        "stg_fct_DemoDonation",
        "map_DemoDonation",
        "fct_DemoDonation",
        "dso_sync_dim_DemoClinic",
        "dso_sync_fct_DemoDonation",
    } <= keys


def test_last_asset_depends_on_the_whole_chain():
    graph = defs.resolve_asset_graph()
    upstream = graph.upstream_key_iterator(dg.AssetKey("dso_sync_fct_DemoDonation"))
    names = {key.to_user_string() for key in upstream}
    assert {"dso_sync_dim_DemoClinic", "fct_DemoDonation", "map_DemoClinic"} <= names


def test_dim_clinic_columns_match():
    assert _staged_columns(dsa.STG_DIM_CLINIC_SQL) == list(dsa.DIM_CLINIC_COLUMNS)
    expected = ["dw_ek_DemoClinic", *dsa.DIM_CLINIC_COLUMNS]
    assert _ddl_columns("dim.DemoClinic") == [*expected, *AUDIT]
    assert _lineage_columns("dim_DemoClinic.yml") == expected


def test_fct_donation_columns_match():
    staged = _staged_columns(dsa.STG_FCT_DONATION_SQL)
    assert staged[:2] == ["clean_code_DemoDonation", "clean_code_DemoClinic"]
    assert staged[2:] == list(dsa.FCT_DONATION_COLUMNS[1:])
    expected = ["dw_ek_DemoDonation", *dsa.FCT_DONATION_COLUMNS]
    assert _ddl_columns("fct.DemoDonation") == [*expected, *AUDIT]
    assert _lineage_columns("fct_DemoDonation.yml") == expected


def test_unknown_clinic_gets_minus_one():
    assert "COALESCE(mc.dw_ek_DemoClinic, -1)" in dsa.FCT_DONATION_MERGE_SQL
    ddl = (EXAMPLE / "ddl" / "03_dim_fct.sql").read_text(encoding="utf-8")
    assert "VALUES (-1, N'UNKNOWN', N'Unknown')" in ddl
