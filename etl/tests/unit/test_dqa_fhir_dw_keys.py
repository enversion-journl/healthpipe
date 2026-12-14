# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DQA checks of the dw-keys on the flat fhir tables: lineage edges and subject coverage."""

import re

import pytest
from dqa.config.fhir_dw_keys_subjects import FHIR_DW_KEYS_SUBJECTS
from dqa.references import load_fhir_dw_key_edges, referential_specs
from DSA.FHIR.SqlOnFhir.DWKeys_dfm import DW_KEYS_CONFIG
from DSA.FHIR.utils.sql_on_fhir.dw_keys import key_columns

pytestmark = pytest.mark.unit


def test_a_version_key_resolves_to_the_version_and_a_role_to_the_dimension_key() -> None:
    """A dw_sk_Borger checked against dw_ek_Borger would pass for a key from another borger."""
    edges = load_fhir_dw_key_edges()
    assert edges
    for e in edges:
        match = re.match(r"^dw_[es]k_([A-Za-z0-9]+)", e.child_column)
        assert match, e
        dimension = match.group(1)
        expected_key = (
            e.child_column if e.child_column.startswith("dw_sk_") else f"dw_ek_{dimension}"
        )
        assert (e.parent_table, e.parent_key) == (f"dim.{dimension}", expected_key), e
        assert e.ignore_values == ("-1",), e


@pytest.mark.parametrize("name", list(DW_KEYS_CONFIG))
def test_every_key_column_is_referentially_checked_once(name: str) -> None:
    """A key column missing ``Type: FK`` in the lineage silently loses its weekly check, and
    one the FHIR subject also checks runs twice."""
    cfg = DW_KEYS_CONFIG[name]
    table = f"fhir.{cfg.table}"
    subject = next(s for s in FHIR_DW_KEYS_SUBJECTS if s.table == table)
    checked = sorted(
        s.params["column"] for s in subject.checks if s.check_type == "referential_integrity"
    )
    assert checked == sorted(key_columns(cfg))
    fhir_checked = {s.params["column"] for s in referential_specs(table)}
    assert not fhir_checked & set(checked)
