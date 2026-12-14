# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit test for the fct.Vareudlevering DDL against the SQL that writes it.

The fact lists its columns by hand in RESOLVE_SQL, MERGE_SQL and INSERT_SQL, so a
column missing from MERGE or INSERT stays silently at its default (-1).
"""

import re

import pytest
from DSA.SQL.fct.fct_Vareudlevering import INSERT_SQL, MERGE_SQL, RESOLVE_SQL
from tests.utils.column_contract_helpers import ddl_columns

pytestmark = [pytest.mark.unit, pytest.mark.erp]


def test_merge_and_insert_write_every_fact_column():
    cols = ddl_columns("03_facts.sql", "fct", "Vareudlevering")
    attrs = [
        c
        for c in cols
        if c not in ("dw_ek_Vareudlevering", "dw_timestamp_insert", "dw_timestamp_update")
    ]
    assert "dw_ek_ILSBruger_ajourfoert_af" in attrs, "DDL parse found the new column"
    for c in attrs:
        assert re.search(rf"\btgt\.{c}\s*=\s*src\.{c}\b", MERGE_SQL), c
        assert re.search(rf"\b{c}\b", INSERT_SQL), c
        assert re.search(rf"\bAS\s+{c}\b|\bsrc\.{c}\b", RESOLVE_SQL), c
