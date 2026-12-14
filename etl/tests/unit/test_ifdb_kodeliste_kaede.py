# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Kodeteksten staar i kodesystemet; koden bliver paa raekken og baerer joinet.

Her testes byggeren, der hoester kodelisterne fra arkivet, og at kodesystemet
synkroniseres til DSO.
"""

import pytest
from DSA.CodeSystem.ifdb.ifdb import (
    KODELISTE_FELTER,
    byg_ifdb_kodelister,
)

pytestmark = pytest.mark.unit


def test_byggeren_udleder_listenavnet_af_koden():
    concepts, properties, flertydige = byg_ifdb_kodelister(
        {
            "arc.ifdb_henvisning.STATUS_KODE": [
                ("PASHenvisning_ks.ur.Henvisningsstatus.Afsluttet", "Afsluttet", 1),
                ("PASHenvisning_ks.ur.Henvisningsstatus.Fejlet", "Fejlet", 1),
            ]
        }
    )
    assert not flertydige
    assert [c["CODE"] for c in concepts] == [
        "PASHenvisning_ks.ur.Henvisningsstatus.Afsluttet",
        "PASHenvisning_ks.ur.Henvisningsstatus.Fejlet",
    ]
    assert {p["VALUE"] for p in properties} == {"PASHenvisning_ks.ur.Henvisningsstatus"}
    assert {p["KEY"] for p in properties} == {"kodeliste"}


def test_byggeren_afviser_en_kode_med_flere_tekster():
    # Er teksten ikke bestemt af koden, er feltet ikke en kodeliste. Den skal blive
    # paa raekken, hvor den historiske ordlyd er bevaret.
    _, _, flertydige = byg_ifdb_kodelister(
        {"arc.ifdb_henvisning.STATUS_KODE": [("a.b.C", "Første ordlyd", 2)]}
    )
    assert flertydige == ["arc.ifdb_henvisning.STATUS_KODE"]


def test_kodesystemet_synkroniseres_til_dso():
    # vw_fhir ligger paa DSO og joiner mod tabellen; uden synk er teksten NULL.
    from DSO.load.sync_configs import CODESYSTEM_SYNC_CONFIGS

    for noegle, tabel in (
        ("codesystem_ifdb_concept", "IFDBConcept"),
        ("codesystem_ifdb_properties", "IFDBProperties"),
    ):
        assert noegle in CODESYSTEM_SYNC_CONFIGS
        assert CODESYSTEM_SYNC_CONFIGS[noegle].table == tabel


def test_byggeren_afviser_samme_kode_med_forskellig_tekst_paa_tvaers_af_felter():
    # Koderne er fuldt kvalificerede, saa det burde ikke ske. Sker det alligevel,
    # ville den sidst indlaeste tekst overskrive den foerste uden en lyd, og
    # joinet i vw_fhir ville give et andet svar end kilderaekken.
    _, _, flertydige = byg_ifdb_kodelister(
        {
            "arc.ifdb_henvisning.STATUS_KODE": [("a.b.C", "Første ordlyd", 1)],
            "arc.ifdb_administrative_procedure.STATUS_CODE": [("a.b.C", "Anden ordlyd", 1)],
        }
    )
    assert flertydige == [
        "arc.ifdb_administrative_procedure.STATUS_CODE (koden findes med anden tekst i et andet felt)"
    ]


def test_samme_kode_med_samme_tekst_er_ikke_en_konflikt():
    # To felter maa gerne dele en kode, saa laenge de er enige om teksten.
    concepts, _, flertydige = byg_ifdb_kodelister(
        {
            "arc.ifdb_henvisning.STATUS_KODE": [("a.b.C", "Samme ordlyd", 1)],
            "arc.ifdb_administrative_procedure.STATUS_CODE": [("a.b.C", "Samme ordlyd", 1)],
        }
    )
    assert flertydige == []
    assert concepts == [{"CODE": "a.b.C", "DISPLAY": "Samme ordlyd"}]


def test_byggerens_deps_daekker_de_arkiver_den_laeser():
    """Et asset, der laeser en tabel uden at afhaenge af den, kan koere foer den er fyldt.

    Feltlisten spaender over to arkivtabeller, ikke én. Staar kun den ene i deps,
    kan byggeren naa at koere, foer den anden er indlaest — og kodelisten bliver
    saa bygget paa et halvt grundlag uden at noget fejler.
    """
    from DSA.CodeSystem.ifdb.ifdb import cs_ifdb_kodelister

    deps = {str(k.to_user_string()) for k in cs_ifdb_kodelister.dependency_keys}
    for tabel in {t for t, _, _ in KODELISTE_FELTER}:
        kerne = tabel.split(".", 1)[1].removeprefix("ifdb_")
        assert any(kerne in d for d in deps), f"{tabel} laeses uden en dep der daekker den: {deps}"
