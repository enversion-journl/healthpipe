# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Tripwires: these sites previously failed SILENTLY GREEN when the key-column
grammar changed (naming overhaul, dw_ek_<PascalTable> grammar). If any assertion
here fails, DWH data-quality coverage or the FK-annotation gate has silently
disappeared — do NOT weaken these to make them pass; fix the regression.
"""

import pytest

pytestmark = pytest.mark.unit


class TestDqaLineageResolvesNewGrammar:
    def test_dw_ek_columns_non_empty_for_fct_fakturalinje(self):
        from dqa.references.lineage import dw_ek_columns

        cols = dw_ek_columns("fct.Fakturalinje")
        assert cols, "dw_ek columns no longer parsed from lineage — DWH DQA dead"
        assert all(c.startswith("dw_ek_") for c in cols)
        assert "dw_ek_Kreditor" in cols

    def test_referential_specs_non_empty_for_fct_fakturalinje(self):
        from dqa.references.lineage import referential_specs

        specs = referential_specs("fct.Fakturalinje")
        assert specs, "RI specs empty — lineage convention parser dead"


class TestLineageCheckerFlagsUnannotatedDwEk:

    def test_old_grammar_no_longer_matches(self):
        """The pre-overhaul spelling must NOT be treated as an FK column."""
        from data_lineage.tools.lineage_ddl_check.checker import (
            _is_relationship_column,
        )

        assert not _is_relationship_column("fct", "Faktura", "DW_EK_Kreditor")


class TestDefinitionsContainsDqaSensors:
    def test_every_dqa_sensor_spec_is_registered(self):
        import definitions
        from dqa.sensors import DQA_AFTER_ETL_SENSOR_SPECS

        assert DQA_AFTER_ETL_SENSOR_SPECS, "no DQA sensor specs found"
        names = {s.name for s in definitions.defs.sensors}
        missing = sorted({spec["name"] for spec in DQA_AFTER_ETL_SENSOR_SPECS} - names)
        assert not missing, f"DQA sensors silently dropped: {missing}"


class TestDiscoveryParsesNewGrammar:

    def test_parse_dim_name_rejects_old_grammar(self):
        from DSA.SQL.checks.discovery import parse_dim_name

        assert parse_dim_name("DW_EK_Kreditor") is None
