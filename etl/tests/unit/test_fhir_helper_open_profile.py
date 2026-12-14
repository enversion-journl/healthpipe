# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""FHIRHelper.open_profile: the URL host selects the profile base, not a substring."""

import pytest
from utils.fhir import fhir_helper
from utils.fhir.fhir_helper import FHIRHelper


@pytest.fixture
def helper(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "docs").mkdir()
    opened: list[str] = []
    monkeypatch.setattr(fhir_helper.webbrowser, "open", opened.append)
    h = FHIRHelper(config_path=str(tmp_path / "missing.yml"))
    h.opened = opened
    return h


@pytest.mark.parametrize(
    ("profile_url", "expected"),
    [
        (
            "http://hl7.dk/fhir/core/StructureDefinition/dk-core-patient",
            "https://hl7.dk/fhir/StructureDefinition/dk-core-patient",
        ),
        (
            "http://hl7.org/fhir/StructureDefinition/Patient|4.0.1",
            "https://hl7.org/fhir/R4/StructureDefinition/Patient",
        ),
        (
            "https://build.fhir.org/ig/hl7dk/dk-core/StructureDefinition-dk-core-patient.html",
            "https://build.fhir.org/ig/hl7dk/dk-core/StructureDefinition-dk-core-patient.html",
        ),
        (
            "https://evil.example/hl7.org/StructureDefinition/Patient",
            "https://evil.example/hl7.org/StructureDefinition/Patient",
        ),
        (
            "https://hl7.org.evil.example/StructureDefinition/Patient",
            "https://hl7.org.evil.example/StructureDefinition/Patient",
        ),
    ],
)
def test_open_profile_routes_on_host(helper, profile_url, expected):
    assert helper.open_profile(profile_url) == expected
    assert helper.opened == [expected]
