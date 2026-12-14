# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for fct.Ordrelinje: its map lookups, DDL contract and user roles."""

import re

import pytest
from DSA.SQL.fct.fct_Ordrelinje import FACT_COLUMNS, RESOLVE_SQL
from DSA.SQL.staging.stg_dim_ILSBruger import sql_join_ilsbruger_initialrolle
from DSA.SQL.staging.stg_fct_Ordrelinje_ils import BUILD_SQL
from tests.utils.column_contract_helpers import ddl_columns

pytestmark = [pytest.mark.unit, pytest.mark.erp]


def test_only_the_pk_lookup_drops_unmatched_lines():
    inner_joined = re.findall(r"\bINNER\s+JOIN\s+\[map\]\.\[(\w+)\]", RESOLVE_SQL, re.IGNORECASE)
    assert inner_joined == ["Ordrelinje"]


def test_ddl_holds_key_fact_columns_and_audit():
    assert ddl_columns("03_facts.sql", "fct", "Ordrelinje") == [
        "dw_ek_Ordrelinje",
        *FACT_COLUMNS,
        "dw_timestamp_insert",
        "dw_timestamp_update",
    ]


@pytest.mark.parametrize(
    ("role", "value"), [("oprettet", "u.opretter"), ("ajourfoert", "u.ajourfoerer")]
)
def test_both_users_look_up_initials_then_bruger_id(role, value):
    assert sql_join_ilsbruger_initialrolle(value, role) in BUILD_SQL
