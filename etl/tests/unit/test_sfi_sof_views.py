# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""SFI-specific assertions on the SOF ViewDefinitions and the SFI_datapoint build view.

Generic checks over every view live in test_sof_view_definitions and
test_sof_ddl_crosscheck; these pin the SFI projection contract.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
VIEW_DEFS_DIR = REPO_ROOT / "DSA" / "FHIR" / "SqlOnFhir" / "view_definitions"
VIEWS_PATH = REPO_ROOT / "infrastructure" / "ddl" / "views" / "fhir" / "01_vw_fhir.sql"

SFI_SYSTEM = "urn:dk:ifdb:sfi"


def _extract_fhir_view_body(views_text: str, view_name: str) -> str:
    match = re.search(
        rf"CREATE\s+OR\s+ALTER\s+VIEW\s+\[fhir\]\.\[{re.escape(view_name)}\]\s+AS(.+?)\bGO\b",
        views_text,
        re.DOTALL | re.IGNORECASE,
    )
    assert match, f"Could not locate fhir.{view_name} view definition block"
    return match.group(1)


def _load_view(name: str) -> dict:
    with open(VIEW_DEFS_DIR / f"{name}.json") as f:
        return json.load(f)


def _columns(view: dict) -> dict[str, str]:
    out: dict[str, str] = {}
    for block in view.get("select", []):
        for col in block.get("column", []):
            out[col["name"]] = col["path"]
        for nested in block.get("select", []):
            for col in nested.get("column", []):
                out[col["name"]] = col["path"]
    return out


@pytest.fixture(scope="module")
def views_text() -> str:
    return VIEWS_PATH.read_text()


@pytest.mark.unit
class TestObservationViewSfiContract:

    def test_observation_element_paths_filter_by_sfi_system(self):
        cols = _columns(_load_view("observation_view"))
        for c in ("element_system", "element_code", "element_display"):
            assert SFI_SYSTEM in cols[c], (
                f"observation_view.{c} must filter on system='{SFI_SYSTEM}' "
                f"so non-SFI codings do not leak into element_*; got: {cols[c]}"
            )


@pytest.mark.unit
class TestQuestionnaireItemViewSfiContract:

    def test_questionnaire_item_sfi_filters_on_code_system(self):
        cols = _columns(_load_view("questionnaire_item_view"))
        for c in ("element_system", "element_code", "element_display"):
            assert "code" in cols[c] and SFI_SYSTEM in cols[c], (
                f"questionnaire_item_view.{c} must read from item.code "
                f"filtered on system='{SFI_SYSTEM}'; got: {cols[c]}"
            )


@pytest.mark.unit
class TestSfiDdlAdditions:

    def test_procedure_supplementary_code_view_excludes_user_selected_primary(self):
        view = _load_view("procedure_supplementary_code_view")
        for_each = [block.get("forEach") for block in view["select"] if block.get("forEach")]
        assert for_each == ["code.coding.where(userSelected.empty() or userSelected = false)"]


@pytest.mark.unit
class TestSfiDatapointView:

    def test_sfi_datapoint_build_drops_no_sfi_rows(self, views_text: str):
        body = _extract_fhir_view_body(views_text, "SFI_datapoint_build")
        assert "[fhir].[Questionnaire_item]" not in body, (
            "QR-item branch must NOT join fhir.Questionnaire_item: that template "
            "is assembled from observed activities and may be incomplete, so "
            "gating on it silently drops clinical answers. element_code is the QR "
            "item's own SFI link_id."
        )
        assert re.search(
            rf"WHERE\s+o\.\[element_system\]\s*=\s*N'{re.escape(SFI_SYSTEM)}'\s*UNION\s+ALL",
            body,
            re.IGNORECASE | re.DOTALL,
        ), "Observation branch must filter on the SFI system and apply no value_* WHERE filter."
