# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Questionnaire and QuestionnaireResponse builders carry no custom extensions."""

from __future__ import annotations

import importlib.util

import pytest

pytestmark = pytest.mark.unit


def _has_module(dotted: str) -> bool:
    return importlib.util.find_spec(dotted) is not None


def _collect_extension_urls(resource_dict: dict) -> set[str]:
    """Recursively collect all ``extension[].url`` values from a FHIR dict."""
    urls: set[str] = set()
    if isinstance(resource_dict, dict):
        for key, value in resource_dict.items():
            if key == "extension" and isinstance(value, list):
                for ext in value:
                    if isinstance(ext, dict) and "url" in ext:
                        url = ext["url"]
                        base = url.split("#")[0]
                        urls.add(base)
                    urls |= _collect_extension_urls(ext)
            else:
                urls |= _collect_extension_urls(value)
    elif isinstance(resource_dict, list):
        for item in resource_dict:
            urls |= _collect_extension_urls(item)
    return urls


@pytest.mark.skipif(
    not _has_module("DSA.FHIR.Questionnaire.Questionnaire_IFDB"),
    reason="Questionnaire builder import is unavailable.",
)
class TestQuestionnaireExtensions:
    """Verify Questionnaire resources carry only allowed extensions."""

    def test_questionnaire_has_no_custom_extensions_by_default(self):
        from DSA.FHIR.Questionnaire.Questionnaire_IFDB import build_questionnaire_from_xml

        xml = """<Resultat>
            <Element>
                <ElementId>edSat</ElementId>
                <Navn>Saturation</Navn>
                <Type>Heltal</Type>
                <Ledetekst>Saturation (%)</Ledetekst>
                <Vaerdi>97</Vaerdi>
            </Element>
        </Resultat>"""
        q = build_questionnaire_from_xml(
            xml,
            aktivitets_id=9001,
            model_name="TestModel",
            model_version="1.0",
        )
        urls = _collect_extension_urls(q)
        assert not urls, f"Questionnaire should use native structure, found extensions: {urls}"


@pytest.mark.skipif(
    not _has_module("DSA.FHIR.QuestionnaireResponse.QuestionnaireResponse_IFDB"),
    reason="QuestionnaireResponse builder import is unavailable.",
)
class TestQuestionnaireResponseExtensions:
    """Verify QR resources carry only allowed extensions."""

    def _build_test_qr(self, xml: str, objekt_id: int = 5001) -> dict:
        from DSA.FHIR.QuestionnaireResponse.QuestionnaireResponse_IFDB import (
            build_questionnaire_response_from_xml,
        )

        row_dict = {
            "OBJEKT_ID": objekt_id,
            "PATIENT_ID": "PAT001",
            "ENCOUNTER_ID": None,
            "OVERSKRIFT": "Test",
            "SLETTET": 0,
            "KLADDE": 0,
            "PERIOD_START": "2026-01-15T10:00:00",
            "MODELLERINGSNAVN": "TestModel",
            "MODELLERINGSVERSION": "1.0",
            "XML": xml,
        }
        return build_questionnaire_response_from_xml(
            row_dict,
            model_name="TestModel",
            model_version="1.0",
        )

    def test_qr_has_no_custom_item_extensions_by_default(self):
        xml = """<Resultat>
            <Element>
                <ElementId>edVal</ElementId>
                <Navn>Vaerdi</Navn>
                <Type>Tekst</Type>
                <Ledetekst>En vaerdi</Ledetekst>
                <Vaerdi>hello</Vaerdi>
            </Element>
        </Resultat>"""
        qr = self._build_test_qr(xml)
        urls = _collect_extension_urls(qr)
        top_level_urls = {u for u in urls if u.startswith(("http://", "urn:"))}
        allowed_qr = {
            "http://example.org/fhir/StructureDefinition/sfiInstanceMeta",
            # Platform-standarden for sletmarkering: de flade tabellers
            # sletteflag-kolonner laeser denne, og alle fire ressourcetyper
            # skriver den nu.
            "urn:fhir:isDeleted",
        }
        unexpected = top_level_urls - allowed_qr
        assert not unexpected, (
            f"QuestionnaireResponse should only use native item fields, "
            f"sfiInstanceMeta and urn:fhir:isDeleted, found unexpected: {unexpected}"
        )

    def test_qr_item_id_is_native_occurrence_key(self):
        xml = """<Resultat>
            <Element>
                <ElementId>edPuls</ElementId>
                <Navn>Puls</Navn>
                <Type>Heltal</Type>
                <Ledetekst>Puls (bpm)</Ledetekst>
                <Vaerdi>72</Vaerdi>
            </Element>
        </Resultat>"""
        qr = self._build_test_qr(xml)
        items = qr.get("item", [])
        assert items, "QR should contain items"
        assert all(item.get("id") for item in items), "QR.item.id is required for SOF item_key"
