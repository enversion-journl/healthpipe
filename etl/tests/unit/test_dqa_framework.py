# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the DQA framework scaffolding: registry, model defaults, the
factory (anchors + bound checks + the per-run config param), and the
remediation-capture guard override. Pure/mock -- no DB.
"""

import pytest
from dqa.config import ALL_SUBJECTS
from dqa.factory import build_all, build_subject
from dqa.model import Cadence, CheckSpecification, DqaSubject, Severity, Track

pytestmark = pytest.mark.unit


def _subject(*checks: CheckSpecification) -> DqaSubject:
    return DqaSubject(
        name="fhir_thing",
        track=Track.FHIR,
        table="fhir.Thing",
        resource_key="mssql_target_staging",
        identity_column="thing_id",
        checks=tuple(checks),
    )


def test_build_subject_emits_anchor_per_cadence_and_named_checks():
    subj = _subject(
        CheckSpecification("not_null", Severity.ERROR, Cadence.DAILY, {"columns": ["thing_id"]}),
        CheckSpecification(
            "uniqueness", Severity.ERROR, Cadence.DAILY, {"grain": "thing_id"}, name_suffix="rid"
        ),
        CheckSpecification("custom_sql", Severity.WARN, Cadence.WEEKLY, {"sql": "SELECT 1"}),
    )
    assets, checks = build_subject(subj)

    anchor_keys = {a.key.to_user_string() for a in assets}
    assert anchor_keys == {"dqa_fhir_thing_daily", "dqa_fhir_thing_weekly"}

    check_names = {next(iter(c.check_keys)).name for c in checks}
    assert check_names == {
        "fhir_thing__not_null",
        "fhir_thing__uniqueness__rid",
        "fhir_thing__custom_sql",
    }


def test_build_all_has_unique_check_names_and_nonzero():
    assets, checks = build_all(ALL_SUBJECTS)
    assert assets and checks
    names = [next(iter(c.check_keys)).name for c in checks]
    assert len(names) == len(set(names)), "duplicate asset-check names across subjects"


def test_max_keys_override_contextvar():
    from dqa.remediation.capture import _max_keys, reset_max_keys_override, set_max_keys_override

    base = _max_keys()
    token = set_max_keys_override(base + 12345)
    try:
        assert _max_keys() == base + 12345
    finally:
        reset_max_keys_override(token)
    assert _max_keys() == base


class TestProcedureAfstemning:
    """Afstemningen for procedurefamilien: daekning pr. kildeskive + kanttilfaelde."""

    def _procedure_subject(self):
        from dqa.config.fhir_subjects import FHIR_SUBJECTS

        return next(s for s in FHIR_SUBJECTS if s.name == "fhir_procedure")

    def test_ris_daekning_matcher_underydelsernes_foraeldrenoegle(self):
        # RIS-procedurer har noeglen OBJEKT_ID:ElementNummer, aldrig OBJEKT_ID alene.
        subject = self._procedure_subject()
        ris = next(c for c in subject.checks if c.name_suffix == "daekning_ris")
        key = "CAST(a.[OBJEKT_ID] AS NVARCHAR(255))"
        for sql in (ris.params["sql"], ris.params["examples_sql"]):
            parent = (
                "LEFT(p.[source_identifier_value], CHARINDEX(N':', "
                "p.[source_identifier_value] + N':') - 1)"
            )
            assert f"{parent} = {key}" in sql
            assert f"p.[source_identifier_value] = {key}" not in sql

    def test_sfi_daekning_afgraenses_via_kodereglerne(self):
        # Afgraensningen genereres af de repo-styrede koderegler -- samme kilde
        # som pipelinens klassifikation -- og maa ALDRIG laese revisionstabellen,
        # som er besluttet fjernet.
        subject = self._procedure_subject()
        sfi = next(c for c in subject.checks if c.name_suffix == "daekning_sfi")
        sql = sfi.params["sql"]
        assert "IFDBAktivitetsresultatRoutingDecision" not in sql
        assert "SKS.a." in sql  # hele SKS-familien er populationen
        for ekskl in ("KPYdelser.", "SKS.a.dia", "SKS.a.til"):
            assert ekskl in sql  # eksklusionerne skal ogsaa med
        for besoeg in ("hbdHjemmebesoeg", "hbdUdebesoeg", "hbdInstitutionsbesoeg"):
            assert besoeg not in sql  # ingen særregel på skematype


class TestIndeksnavne:
    """Postgres afkorter identifikatorer til 63 tegn. Kolliderer to afkortede
    indeksnavne, no-opper CREATE INDEX IF NOT EXISTS lydløst, og indekset
    findes aldrig — det skete for diagnosefamiliens præfiks-indeks og kostede
    en fuld indeksscanning pr. opslag i oprydningen (33 ms mod 0,05 ms)."""

    def test_afkortede_indeksnavne_kolliderer_ikke(self):
        from infrastructure.assets.fhir_ifdb_infrastructure import (
            _prefix_index_name,
            _unique_index_name,
        )
        from utils.fhir.identifier_index_names import sanitize_system_for_identifier
        from utils.fhir.index_config import (
            IDENTIFIER_PREFIX_INDEX_SPECS,
            IDENTIFIER_UNIQUE_INDEX_SPECS,
        )

        navne: dict[str, tuple] = {}
        for rt, system in IDENTIFIER_UNIQUE_INDEX_SPECS:
            navn = _unique_index_name(rt, system)[:63]
            assert navn not in navne, f"kollision: {navn} ({navne[navn]} vs {(rt, system)})"
            navne[navn] = (rt, system, "uniq")
        for rt, system in IDENTIFIER_PREFIX_INDEX_SPECS:
            tbl, safe = rt.lower(), sanitize_system_for_identifier(system)
            navn = _prefix_index_name(tbl, safe)[:63]
            assert navn not in navne, f"kollision: {navn} ({navne[navn]} vs {(rt, system)})"
            navne[navn] = (rt, system, "prefix")

    def test_oprydning_af_gamle_praefiksnavne_rammer_ikke_et_unikt_indeks(self):
        """Fase 1b dropper det gamle praefiks-navn; er det et navn, et unikt indeks
        staar eller stod under, slettes det unikke indeks og bygges forfra."""
        from infrastructure.assets.fhir_ifdb_infrastructure import (
            _legacy_truncated_unique_index_name,
            _superseded_prefix_index_name,
            _unique_index_name,
        )
        from utils.fhir.index_config import (
            IDENTIFIER_PREFIX_INDEX_SPECS,
            IDENTIFIER_UNIQUE_INDEX_SPECS,
        )

        unikke = {
            navn
            for rt, system in IDENTIFIER_UNIQUE_INDEX_SPECS
            for navn in (
                _unique_index_name(rt, system)[:63],
                _legacy_truncated_unique_index_name(rt, system),
            )
            if navn
        }
        gamle = {
            (rt, system): _superseded_prefix_index_name(rt, system)
            for rt, system in IDENTIFIER_PREFIX_INDEX_SPECS
        }
        assert any(gamle.values()), "ingen praefiks-spec har et gammelt navn at rydde op"
        for par, navn in gamle.items():
            assert navn not in unikke, f"{par}: oprydningen ville droppe det unikke indeks {navn}"

    def test_practitionerrole_uniqnavn_afkortes_ikke(self):
        """Navnet skal vaere det samme, foer og efter Postgres har set det.

        Bliver det afkortet, slaar oprydningen af INVALID indekser aldrig op
        paa den gemte raekke, og CREATE ... IF NOT EXISTS no-opper derefter mod
        det afkortede navn — saa et mislykket byg meldes som succes paa hver
        eneste foelgende koersel, mens indekset haandhaever ingenting.
        """
        from infrastructure.assets.fhir_ifdb_infrastructure import _unique_index_name
        from utils.fhir.identifier_systems import SYSTEM_SILKEBORGDATA_TJENESTENUMMER

        navn = _unique_index_name("PractitionerRole", SYSTEM_SILKEBORGDATA_TJENESTENUMMER)
        assert navn == navn[:63], f"{navn} er {len(navn)} tegn og bliver afkortet"
        assert navn.endswith("_uniq"), "kendetegnet _uniq maa ikke kunne klippes af"

    def test_override_afloeser_det_afkortede_navn(self):
        """Det gamle, afkortede navn skal kunne ryddes op, ikke blive staaende.

        dev har indekset under det afkortede navn fra 2026-09-22. Uden
        oprydning staar to unikke indekser paa samme udtryk.
        """
        from infrastructure.assets.fhir_ifdb_infrastructure import (
            _legacy_truncated_unique_index_name,
        )
        from utils.fhir.identifier_systems import SYSTEM_CPR, SYSTEM_SILKEBORGDATA_TJENESTENUMMER

        gammelt = _legacy_truncated_unique_index_name(
            "PractitionerRole", SYSTEM_SILKEBORGDATA_TJENESTENUMMER
        )
        assert gammelt == "idx_practitionerrole_urn_source_silkeborgdata_tjenestenummer_un"
        # Par uden override har intet gammelt navn og skal ikke droppe noget.
        assert _legacy_truncated_unique_index_name("Practitioner", SYSTEM_CPR) is None

    def test_overrides_er_gyldige_og_daekker_kun_kendte_par(self):
        from utils.fhir.index_config import (
            IDENTIFIER_UNIQUE_INDEX_NAME_OVERRIDES,
            IDENTIFIER_UNIQUE_INDEX_SPECS,
        )

        specs = set(IDENTIFIER_UNIQUE_INDEX_SPECS)
        for par, navn in IDENTIFIER_UNIQUE_INDEX_NAME_OVERRIDES.items():
            assert par in specs, f"{par} er ikke i IDENTIFIER_UNIQUE_INDEX_SPECS"
            assert len(navn) <= 63, f"{navn} er selv over graensen"

    def test_praefiksnavne_beholder_kendetegnet_efter_afkortning(self):
        from infrastructure.assets.fhir_ifdb_infrastructure import _prefix_index_name

        kort = _prefix_index_name("procedure", "urn_source_ifdb_ris_ydelse")
        assert kort.endswith("_prefix") and len(kort) <= 63
        langt = _prefix_index_name("condition", "urn_source_ifdb_aktivitetsresultat_xml_condition")
        assert "_pfx_" in langt and len(langt) <= 63
