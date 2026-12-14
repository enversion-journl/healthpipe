# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Patient ViewDefinition structure tests.

Holds the two patient ViewDefinitions to the lineage spec in
data_lineage/fhir/fhir_patient*.yml and pins their row grain. The generic
structural validation lives in test_sof_view_definitions.py.
"""

import json
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.unit

VIEW_DEFS_DIR = (
    Path(__file__).resolve().parents[2] / "DSA" / "FHIR" / "SqlOnFhir" / "view_definitions"
)


def _load(name: str) -> dict:
    with open(VIEW_DEFS_DIR / f"{name}.json") as f:
        return json.load(f)


LINEAGE_DIR = Path(__file__).resolve().parents[2] / "data_lineage" / "fhir"
# Written by the load; a view may leave them out.
_NOT_PROJECTED = {"created_at", "last_updated", "dw_is_deleted"}


def _all_columns(select: list[dict]) -> set[str]:
    cols = set()
    for block in select:
        cols.update(c["name"] for c in block.get("column", []))
        cols |= _all_columns(block.get("select", []))
        cols |= _all_columns(block.get("unionAll", []))
    return cols


@pytest.mark.parametrize(
    ("view_name", "lineage_file"),
    [("patient_view", "fhir_patient.yml"), ("patient_address_view", "fhir_patient_address.yml")],
)
def test_view_projects_exactly_the_lineage_columns(view_name, lineage_file):
    lineage = yaml.safe_load((LINEAGE_DIR / lineage_file).read_text(encoding="utf-8"))
    declared = set(lineage["dso_lineage"]["Columns"])
    projected = _all_columns(_load(view_name)["select"])
    assert projected, f"{view_name} projects no columns"
    assert projected <= declared, f"not in lineage: {sorted(projected - declared)}"
    assert declared - projected <= _NOT_PROJECTED, f"not projected: {sorted(declared - projected)}"


class TestPatientDemoView:
    """patient_view: one row per patient_id (no address fields)."""

    def test_uses_name_official_slice_not_foreach(self):
        """Name flattens via .where(use='official') not forEach — one row per patient."""
        vd = _load("patient_view")
        for block in vd["select"]:
            assert "forEach" not in block, (
                "patient_view should not use forEach (would multiply rows). "
                f"Found forEach: {block.get('forEach')}"
            )


class TestPatientAddressView:
    """patient_address_view: one row per (patient_id × address.period.start)."""

    def test_has_for_each_or_null_on_address(self):
        vd = _load("patient_address_view")
        address_blocks = [b for b in vd["select"] if b.get("forEachOrNull") == "address"]
        assert (
            len(address_blocks) == 1
        ), "patient_address_view must have exactly one forEachOrNull: address block"

    def test_protection_mask_clears_every_address_detail(self):
        """A protected citizen's retired rows keep only the key, period, use and marker."""
        from DSA.FHIR.utils.sql_on_fhir.sof_utils import SOF_RESOURCE_CONFIGS

        mask = SOF_RESOURCE_CONFIGS["patient_address_view"]["child_grain_mask"]
        kept = {
            "patient_id",
            "address_period_start",
            "address_period_end",
            "address_use",
            "address_official",
            mask["marker_column"],
        }
        uncleared = (
            _all_columns(_load("patient_address_view")["select"])
            - kept
            - set(mask["cleared_columns"])
        )
        assert not uncleared, f"the protection mask leaves {sorted(uncleared)} on retired rows"
