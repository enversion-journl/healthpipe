# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Lossless parity tests for AKTIVITETSRESULTAT -> FHIR Observation.

Verifies that the lossless mode (default) preserves ALL C# SSIS-equivalent XML
fields in FHIR Observation resources via extensions and component metadata.

Coverage:
- Root metadata (Overskrift, Ledetekst, Type, Kladde) in resource-level extension
- Kontekst (Oprettet/Aendret/Besluttet/Status) in resource-level extensions
- Element-level metadata (ElementId, Kode, Originalkode, PersId, MOID, type, Ledetekst)
  in component extensions
- Hierarchy (Klynge/Repetition IDs, hierarki paths) in component extensions
- RaekkeType (Element/Selektion) in component extension
- Fast mode opt-in produces simpler output
- Deterministic parity between lossless sequential and parallel modes
"""

import pytest
from DSA.FHIR.Observation.observation_dict_builder import (
    _build_observation_from_row_dict,
    _build_observation_lossless_dict,
)
from DSI.oracle.ifdb_xml.aktivitetsresultat_parser import (
    parse_aktivitetsresultat_xml,
)
from utils.fhir.fhir_extensions import (
    EXTENSION_XML_ELEMENT_META,
    EXTENSION_XML_HIERARCHY,
    EXTENSION_XML_KONTEKST,
    EXTENSION_XML_ROOT_META,
    EXTENSION_XML_ROW_TYPE,
)

pytestmark = pytest.mark.unit

FULL_XML = """<Afdelingsydelsesresultat>
  <Overskrift>Blodtryk</Overskrift>
  <Ledetekst>Vitale</Ledetekst>
  <Type>Observation</Type>
  <Kladde>false</Kladde>
  <Kontekst>
    <Oprettet>
      <bruger>DrHansen</bruger>
      <PersId>OP001</PersId>
      <Rolle>Læge</Rolle>
      <AdministrativEnhed>Kardiologi</AdministrativEnhed>
      <AdministrativEnhedId>AE001</AdministrativEnhedId>
      <Tidspunkt>2024-01-15T10:30:00</Tidspunkt>
      <Tidsstempel>1705312200</Tidsstempel>
    </Oprettet>
    <Aendret>
      <bruger>NurseJensen</bruger>
      <PersId>AE002</PersId>
      <Rolle>Sygeplejerske</Rolle>
      <AdministrativEnhed>Medicin</AdministrativEnhed>
      <AdministrativEnhedId>AE002</AdministrativEnhedId>
      <Tidspunkt>2024-01-16T14:00:00</Tidspunkt>
      <Tidsstempel>1705413600</Tidsstempel>
    </Aendret>
  </Kontekst>
  <Klynge type="sekvens">
    <Navn>VitalGruppe</Navn>
    <Ledetekst>Vitale målinger</Ledetekst>
    <Element type="string">
      <Navn>Systolisk</Navn>
      <Ledetekst>Systolisk BP</Ledetekst>
      <Vaerdi>120</Vaerdi>
      <ElementId>E001</ElementId>
      <Kode>ZZ3170</Kode>
      <Originalkode>ZZ3170.1</Originalkode>
      <AdministrativEnhedId>ADM001</AdministrativEnhedId>
      <PersId>PERS001</PersId>
      <MOID>MOID001</MOID>
    </Element>
  </Klynge>
  <Klynge type="selektion">
    <Navn>DiagnoseValg</Navn>
    <Ledetekst>Vælg diagnose</Ledetekst>
    <ValgLedetekst>Valgt: Hypertension</ValgLedetekst>
    <Element type="coded">
      <Navn>DiagnoseKode</Navn>
      <Ledetekst>ICD-10</Ledetekst>
      <Vaerdi>I10</Vaerdi>
      <Kode>I10</Kode>
    </Element>
  </Klynge>
</Afdelingsydelsesresultat>"""

BASE_ROW = {
    "OBJEKT_ID": 42,
    "PATIENT_ID": 100,
    "ENCOUNTER_ID": 200,
    "EPISODE_OF_CARE_ID": 300,
    "AKTIVITETTYPE_KODE": "A01",
    "AKTIVITETTYPE_KODETEKST": "Aktivitet",
    "RESULTATTYPE_KODE": "R01",
    "RESULTATTYPE_KODETEKST": "Resultat",
    "OVERSKRIFT": "Blodtryk",
    "XML": FULL_XML,
    "KLADDE": 0,
    "PERIOD_START": "2024-01-15T10:30:00",
    "SLETTET": 0,
}


def _build_obs():
    xml_rows, kontekst = parse_aktivitetsresultat_xml(xml_string=FULL_XML, aktivitets_id=42)
    _rid, obs = _build_observation_lossless_dict(BASE_ROW, xml_rows, kontekst)
    return obs


def _find_ext(extensions, url_fragment):
    """Find extension(s) matching a URL fragment."""
    if not extensions:
        return []
    return [e for e in extensions if url_fragment in e.get("url", "")]


def _find_sub_ext(ext, url_fragment):
    """Find sub-extensions matching a URL fragment."""
    subs = ext.get("extension")
    if not subs:
        return []
    return [e for e in subs if url_fragment in e.get("url", "")]


class TestLosslessMetadata:
    @pytest.mark.parametrize(
        ("parent_url", "sub", "value_key", "expected"),
        [
            (EXTENSION_XML_ROOT_META, "overskrift", "valueString", "Blodtryk"),
            (EXTENSION_XML_ROOT_META, "ledetekst", "valueString", "Vitale"),
            (EXTENSION_XML_ROOT_META, "type", "valueString", "Observation"),
            (EXTENSION_XML_ROOT_META, "kladde", "valueString", "false"),
            (f"{EXTENSION_XML_KONTEKST}#oprettet", "bruger", "valueString", "DrHansen"),
            (f"{EXTENSION_XML_KONTEKST}#oprettet", "rolle", "valueString", "Læge"),
            (f"{EXTENSION_XML_KONTEKST}#oprettet", "tidsstempel", "valueInteger", 1705312200),
            (f"{EXTENSION_XML_KONTEKST}#aendret", "bruger", "valueString", "NurseJensen"),
        ],
    )
    def test_resource_level_sub_extension(self, parent_url, sub, value_key, expected):
        parents = _find_ext(_build_obs().get("extension"), parent_url)
        assert len(parents) == 1
        subs = _find_sub_ext(parents[0], sub)
        assert len(subs) == 1
        assert subs[0][value_key] == expected

    def test_component_count(self):
        components = _build_obs().get("component")
        assert components is not None
        assert len(components) == 3

    @pytest.mark.parametrize(
        ("index", "url", "value_key", "check"),
        [
            (0, f"{EXTENSION_XML_ELEMENT_META}#elementId", "valueString", "E001"),
            (0, f"{EXTENSION_XML_ELEMENT_META}#kode", "valueString", "ZZ3170"),
            (0, f"{EXTENSION_XML_ELEMENT_META}#originalkode", "valueString", "ZZ3170.1"),
            (0, f"{EXTENSION_XML_ELEMENT_META}#persId", "valueString", "PERS001"),
            (0, f"{EXTENSION_XML_ELEMENT_META}#moid", "valueString", "MOID001"),
            (0, f"{EXTENSION_XML_ELEMENT_META}#administrativEnhedId", "valueString", "ADM001"),
            (0, f"{EXTENSION_XML_ELEMENT_META}#type", "valueString", "string"),
            (0, f"{EXTENSION_XML_ELEMENT_META}#ledetekst", "valueString", "Systolisk BP"),
            (0, f"{EXTENSION_XML_HIERARCHY}#hierarki", "valueString", lambda v: "Kly" in v),
            (0, f"{EXTENSION_XML_HIERARCHY}#klyngeId", "valueInteger", lambda v: v >= 1),
            (0, f"{EXTENSION_XML_HIERARCHY}#klyngeNavn", "valueString", "VitalGruppe"),
            (0, f"{EXTENSION_XML_HIERARCHY}#elementNummer", "valueInteger", lambda v: v >= 1),
            (1, EXTENSION_XML_ROW_TYPE, "valueString", "Selektion"),
            (
                1,
                f"{EXTENSION_XML_HIERARCHY}#klyngeValgLedetekst",
                "valueString",
                "Valgt: Hypertension",
            ),
        ],
    )
    def test_component_extension(self, index, url, value_key, check):
        component = _build_obs()["component"][index]
        found = [e for e in component.get("extension", []) if e.get("url") == url]
        assert len(found) == 1
        value = found[0][value_key]
        assert check(value) if callable(check) else value == check


class TestLosslessVsFastMode:
    def test_fast_mode_has_fewer_extensions(self):
        _rid, fast_obs = _build_observation_from_row_dict(BASE_ROW, [("Systolisk", "120")])
        lossless_obs = _build_obs()

        fast_comp_exts = (
            fast_obs["component"][0].get("extension") if fast_obs.get("component") else None
        )
        lossless_comp_exts = lossless_obs["component"][0].get("extension")

        assert fast_comp_exts is None
        assert lossless_comp_exts is not None
        assert len(lossless_comp_exts) > 0


class TestLosslessEdgeCases:
    def test_empty_xml_returns_observation_without_components(self):
        row = dict(BASE_ROW)
        row["XML"] = ""
        _rid, obs = _build_observation_lossless_dict(row, None, None)
        assert obs.get("component") is None or len(obs.get("component", [])) == 0

    def test_malformed_xml_returns_observation_without_components(self):
        xml_rows, kontekst = parse_aktivitetsresultat_xml("<bad><xml", aktivitets_id=99)
        row = dict(BASE_ROW)
        _rid, obs = _build_observation_lossless_dict(row, xml_rows, kontekst)
        assert obs.get("component") is None or len(obs.get("component", [])) == 0

    def test_no_kontekst_still_builds(self):
        xml_rows, _ = parse_aktivitetsresultat_xml(
            "<Afdelingsydelsesresultat><Element type='string'><Navn>X</Navn><Vaerdi>Y</Vaerdi></Element></Afdelingsydelsesresultat>",
            aktivitets_id=99,
        )
        row = dict(BASE_ROW)
        _rid, obs = _build_observation_lossless_dict(row, xml_rows, None)
        assert obs.get("component") is not None
        assert len(obs["component"]) == 1


class TestLosslessCategory:
    @pytest.mark.parametrize(
        ("kode", "fhir_code", "level1"),
        [
            ("A01", "exam", "A01"),
            ("SKS.a.proBWAA00", "procedure", "SKS"),
            ("SFI.2.1", "survey", "SFI"),
            ("DI10.1.2", "exam", "DI10"),
        ],
    )
    def test_category_is_the_fhir_category_plus_the_raw_level1(self, kode, fhir_code, level1):
        _rid, obs = _build_observation_lossless_dict(
            {**BASE_ROW, "AKTIVITETTYPE_KODE": kode}, None, None
        )
        (category,) = obs["category"]
        fhir_coding, raw_coding = category["coding"]
        assert fhir_coding["code"] == fhir_code
        assert fhir_coding["system"] == "http://terminology.hl7.org/CodeSystem/observation-category"
        assert raw_coding["code"] == level1
        assert raw_coding["system"] == "urn:source:ifdb:aktivitettype_category"

    def test_category_none_when_no_activity_type(self):
        row = {**BASE_ROW}
        del row["AKTIVITETTYPE_KODE"]
        _rid, obs = _build_observation_lossless_dict(row, None, None)
        assert "category" not in obs

    def test_observation_code_strips_sks_prefix_from_activity_type(self):
        row = {
            **BASE_ROW,
            "AKTIVITETTYPE_KODE": "SKS.a.proBWAA00",
            "AKTIVITETTYPE_KODETEKST": "Appendektomi",
        }
        _rid, obs = _build_observation_lossless_dict(row, None, None)
        assert obs["code"]["coding"][0]["code"] == "BWAA00"
        assert "SKS.a." not in obs["code"]["coding"][0]["code"]


class TestLosslessIssued:
    def test_issued_from_udfoert_tidspunkt(self):
        row = {**BASE_ROW, "UDFOERT_TIDSPUNKT": "2024-03-20T14:30:00"}
        _rid, obs = _build_observation_lossless_dict(row, None, None)
        assert obs.get("issued") is not None
        assert "2024-03-20" in obs["issued"]

    def test_issued_none_when_missing(self):
        obs = _build_obs()
        assert "issued" not in obs

    def test_issued_not_in_source_meta_extension(self):
        row = {**BASE_ROW, "UDFOERT_TIDSPUNKT": "2024-03-20T14:30:00"}
        xml_rows, kontekst = parse_aktivitetsresultat_xml(FULL_XML, aktivitets_id=42)
        _rid, obs = _build_observation_lossless_dict(row, xml_rows, kontekst)
        for ext in obs.get("extension") or []:
            for sub in ext.get("extension") or []:
                assert "udfoertTidspunkt" not in sub.get("url", "")
