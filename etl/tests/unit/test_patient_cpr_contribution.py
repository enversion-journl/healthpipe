# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Register contribution from synthetic archive rows, no database; DDL contract checked last."""

import re
from contextlib import contextmanager
from dataclasses import replace
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from DSA.FHIR.Patient import patient_cpr_contribution as modul
from DSA.FHIR.Patient.patient_builder import (
    build,
    build_with_periods,
    contributions_from_ifdb,
)
from DSA.FHIR.Patient.patient_contributions import USE_OLD, stub_contribution
from DSA.FHIR.Patient.patient_cpr_contribution import (
    REGISTER_TABLES,
    RegisterPerson,
    RegisterRows,
    contribution_from_register,
    fetch_register_rows,
    register_person,
)
from DSA.FHIR.Patient.patient_identity import Person
from DSA.FHIR.Patient.patient_ownership import SOURCE_CPR, SOURCE_HAIBA, SOURCE_IFDB
from utils.fhir.fhir_extensions import (
    EXTENSION_ADDRESS_KVHX,
    EXTENSION_ADDRESS_OFFICIAL,
    EXTENSION_ADDRESS_PARISH,
    EXTENSION_ADDRESS_PROTECTION,
    EXTENSION_CPR_UPDATED,
    EXTENSION_DK_MUNICIPALITY_CODES,
    EXTENSION_FATHER_IDENTIFIER,
    EXTENSION_MOTHER_IDENTIFIER,
    EXTENSION_PATIENT_CITIZENSHIP,
    EXTENSION_PERSON_STATUS,
    EXTENSION_RESIDENCE_PARISH,
    EXTENSION_SPOUSE_IDENTIFIER,
)
from utils.fhir.identifier_systems import (
    SYSTEM_CPR,
    SYSTEM_CPR_LANDEKODE,
    SYSTEM_CPR_PERSON_ID,
    SYSTEM_IFDB_PATIENT_ID,
    SYSTEM_V3_MARITAL_STATUS,
)

pytestmark = pytest.mark.unit

PNR = "0000000001"
PNR_OLD = "0000000009"
PNR_MOR = "0000000002"


def _register(**overrides) -> RegisterPerson:
    """A full, synthetic register person; individual parts can be overridden or removed."""
    fields = {
        "person": {"pnr": PNR, "status": "01", "koen": "K", "foed_dt": "1980-01-01"},
        "address": {
            "pnr": PNR,
            "komkod": "0461",
            "husnr": "0012",
            "etage": "st",
            "sidedoer": "th",
            "tilflydto": "201503010000",
            "vejnvn": "Testvej",
            "adresse_uuid": "0a3f5089-0000-32b8-e044-0003ba298018",
        },
        "plain_address": {
            "pnr": PNR,
            "adrnvn": "Test Testesen",
            "standardadr": "Testvej 12, st. th.",
            "bynavn": "Odense C",
            "postnr": "5000",
            "postdisttxt": "Odense C",
        },
        "name": {"pnr": PNR, "fornvn": "Test Anna", "melnvn": "Mellem", "efternvn": "Testesen"},
        "citizenship": {"pnr": PNR, "landekode": "5100"},
        "marital": {"pnr": PNR, "civst": "G"},
        "parents": {"pnr": PNR, "pnrmor": PNR_MOR, "pnrfar": "0000000000"},
        "person_id": {"pnr": PNR, "person_id": "PID-1"},
        "protections": ({"pnr": PNR, "beskyttype": "0001", "slet_dt_beskyttelse": ""},),
        "history_addresses": (
            {
                "pnr": PNR,
                "annkor": "",
                "komkod": "0461",
                "tilflydto": "200001010000",
                "fraflydto": "201002280000",
                "adresse_uuid": "u-1",
            },
            {
                "pnr": PNR,
                "annkor": "",
                "komkod": "0461",
                "tilflydto": "201003010000",
                "fraflydto": "201502280000",
                "adresse_uuid": "u-2",
            },
            {  # cancelled: does not count
                "pnr": PNR,
                "annkor": "A",
                "komkod": "0461",
                "tilflydto": "199001010000",
                "fraflydto": "199912310000",
                "adresse_uuid": "u-x",
            },
        ),
    }
    fields.update(overrides)
    return RegisterPerson(**fields)


def _ids(patient, system):
    return [(i.value, i.use) for i in patient.identifier or [] if i.system == system]


def _ext(patient, url):
    return next((e for e in patient.extension or [] if e.url == url), None)


# ------------------------------------------------------------------ identity and status


def test_contribution_is_the_registers_and_carries_only_the_registers_fields():
    c = contribution_from_register(_register(), current_cpr=PNR, historical_cprs=[PNR_OLD])
    assert c.source == SOURCE_CPR
    p = c.resource
    assert p.id is None and p.meta is None
    assert _ids(p, SYSTEM_CPR) == [(PNR, None), (PNR_OLD, USE_OLD)]
    assert _ids(p, SYSTEM_CPR_PERSON_ID) == [("PID-1", None)]
    assert _ids(p, SYSTEM_IFDB_PATIENT_ID) == []
    assert p.generalPractitioner is None


def test_status_is_answered_explicitly_also_when_the_answer_is_no():
    levende = contribution_from_register(_register(), current_cpr=PNR).resource
    assert levende.active is True and levende.deceasedBoolean is False
    doed = contribution_from_register(
        _register(person={"pnr": PNR, "status": "90", "koen": "M", "foed_dt": "1950-05-05"}),
        current_cpr=PNR,
    ).resource
    assert doed.active is False and doed.deceasedBoolean is True and doed.gender == "male"


def test_previous_numbers_come_from_the_identity_and_are_not_duplicated():
    p = contribution_from_register(
        _register(), current_cpr=PNR, historical_cprs=[PNR_OLD, PNR, PNR_OLD, " "]
    ).resource
    assert _ids(p, SYSTEM_CPR) == [(PNR, None), (PNR_OLD, USE_OLD)]


# ------------------------------------------------------------------ demographics


def test_name_gender_birth_date_marital_status_and_citizenship():
    p = contribution_from_register(_register(), current_cpr=PNR).resource
    (navn,) = p.name
    assert navn.use == "official"
    assert navn.given == ["Test", "Anna", "Mellem"] and navn.family == "Testesen"
    assert navn.text == "Test Testesen"
    assert p.gender == "female" and str(p.birthDate) == "1980-01-01"
    (kodning,) = p.maritalStatus.coding
    assert (kodning.system, kodning.code, kodning.display) == (
        SYSTEM_V3_MARITAL_STATUS,
        "M",
        "Married",
    )
    assert p.maritalStatus.text == "gift"
    borger = _ext(p, EXTENSION_PATIENT_CITIZENSHIP)
    (kode,) = borger.extension
    assert kode.url == "code"
    assert kode.valueCodeableConcept.coding[0].system == SYSTEM_CPR_LANDEKODE
    assert kode.valueCodeableConcept.coding[0].code == "5100"


DK_MARITAL = "http://hl7.dk/fhir/core/CodeSystem/dk-marital-status"


@pytest.mark.parametrize(
    ("civst", "system", "kode", "tekst"),
    [
        ("G", SYSTEM_V3_MARITAL_STATUS, "M", "gift"),
        ("P", DK_MARITAL, "P", "registreret partnerskab"),
    ],
)
def test_marital_status_is_mapped_as_dk_core(civst, system, kode, tekst):
    p = contribution_from_register(
        _register(marital={"pnr": PNR, "civst": civst}), current_cpr=PNR
    ).resource
    (kodning,) = p.maritalStatus.coding
    assert (kodning.system, kodning.code) == (system, kode)
    assert p.maritalStatus.text == tekst


def test_dead_is_not_a_marital_status():
    """dk-core: marital status D is recorded in Patient.deceased, not in maritalStatus."""
    p = contribution_from_register(
        _register(marital={"pnr": PNR, "civst": "D"}), current_cpr=PNR
    ).resource
    assert p.maritalStatus is None


def test_unknown_marital_status_and_zero_country_code_are_not_asserted():
    p = contribution_from_register(
        _register(
            marital={"pnr": PNR, "civst": "?"}, citizenship={"pnr": PNR, "landekode": "0000"}
        ),
        current_cpr=PNR,
    ).resource
    assert p.maritalStatus is None and _ext(p, EXTENSION_PATIENT_CITIZENSHIP) is None


def test_parents_only_when_the_number_is_filled_in():
    p = contribution_from_register(_register(), current_cpr=PNR).resource
    mor = _ext(p, EXTENSION_MOTHER_IDENTIFIER)
    assert mor.valueIdentifier.system == SYSTEM_CPR and mor.valueIdentifier.value == PNR_MOR
    assert _ext(p, EXTENSION_FATHER_IDENTIFIER) is None


def test_zero_date_unknown_gender_and_missing_name_become_nothing():
    p = contribution_from_register(
        _register(
            person={"pnr": PNR, "status": "01", "koen": "X", "foed_dt": "0000-00-00"},
            name={"pnr": PNR, "fornvn": "", "melnvn": "", "efternvn": ""},
        ),
        current_cpr=PNR,
    ).resource
    assert p.birthDate is None and p.name is None and p.gender is None


# ------------------------------------------------------------------ addresses


def test_all_address_periods_become_versions_with_the_current_one_last():
    p = contribution_from_register(_register(), current_cpr=PNR).resource
    perioder = [
        (str(a.period.start), str(a.period.end) if a.period.end else None) for a in p.address
    ]
    assert perioder == [
        ("2000-01-01", "2010-02-28"),
        ("2010-03-01", "2015-02-28"),
        ("2015-03-01", None),
    ]
    assert [a.use for a in p.address] == ["old", "old", "home"]
    aktuel = p.address[-1]
    assert aktuel.line == ["Testvej 12, st. th."]
    assert aktuel.postalCode == "5000" and aktuel.city == "Odense C" and aktuel.country == "DK"
    urls = [e.url for e in aktuel.extension]
    assert urls == [
        EXTENSION_ADDRESS_OFFICIAL,
        EXTENSION_DK_MUNICIPALITY_CODES,
        EXTENSION_ADDRESS_KVHX,
    ]
    assert aktuel.extension[1].valueCodeableConcept.coding[0].code == "0461"
    assert aktuel.extension[2].valueString.startswith("0a3f5089")
    # Historical addresses: no street name is invented; municipality and DAR key are carried.
    historisk = p.address[0]
    assert historisk.line is None and historisk.city is None
    assert [e.url for e in historisk.extension] == [
        EXTENSION_DK_MUNICIPALITY_CODES,
        EXTENSION_ADDRESS_KVHX,
    ]


def test_same_period_start_gives_one_version_and_the_current_one_wins():
    reg = _register(
        history_addresses=(
            {
                "pnr": PNR,
                "annkor": "",
                "komkod": "0461",
                "tilflydto": "200001010000",
                "fraflydto": "200501010000",
                "adresse_uuid": "kort",
            },
            {
                "pnr": PNR,
                "annkor": "",
                "komkod": "0461",
                "tilflydto": "200001010000",
                "fraflydto": "201002280000",
                "adresse_uuid": "lang",
            },
            {
                "pnr": PNR,
                "annkor": "",
                "komkod": "0461",
                "tilflydto": "201503010000",
                "fraflydto": "",
                "adresse_uuid": "som-aktuel",
            },
            {
                "pnr": PNR,
                "annkor": "",
                "komkod": "0461",
                "tilflydto": "000000000000",
                "fraflydto": "",
                "adresse_uuid": "uden-start",
            },
        )
    )
    p = contribution_from_register(reg, current_cpr=PNR).resource
    assert [str(a.period.start) for a in p.address] == ["2000-01-01", "2015-03-01"]
    assert p.address[0].extension[-1].valueString == "lang"
    assert p.address[1].use == "home"


def test_current_address_without_plain_text_is_composed_from_002():
    p = contribution_from_register(_register(plain_address=None), current_cpr=PNR).resource
    aktuel = p.address[-1]
    assert aktuel.line == ["Testvej 12 st th"] and aktuel.postalCode is None


def test_without_addresses_no_address_is_asserted():
    p = contribution_from_register(
        _register(address=None, plain_address=None, history_addresses=()), current_cpr=PNR
    ).resource
    assert p.address is None


_VEJE = {
    "04610123": {"vejnavn": "Gammel Vej", "postnr": None, "postdistrikt": None},
    "04610123012A": {"vejnavn": None, "postnr": "5200", "postdistrikt": "Odense V"},
    "04610456": {"vejnavn": "Ny Vej", "postnr": "5000", "postdistrikt": "Odense C"},
    "04619901": {"vejnavn": "Ukendt adresse", "postnr": None, "postdistrikt": None},
}


def _historisk(vejkod: str, husnr: str) -> dict:
    return {
        "pnr": PNR,
        "annkor": "",
        "komkod": "0461",
        "vejkod": vejkod,
        "husnr": husnr,
        "etage": "1",
        "sidedoer": "tv",
        "tilflydto": "200001010000",
        "fraflydto": "201002280000",
        "adresse_uuid": "u-1",
    }


@pytest.mark.parametrize(
    "vejkod,husnr,forventet",
    [
        # The road has several postcodes: the house number's wins.
        ("0123", "012A", (["Gammel Vej 12A 1 tv"], "5200", "Odense V")),
        # A house number the table does not know: the road's only postcode.
        ("0456", "0003", (["Ny Vej 3 1 tv"], "5000", "Odense C")),
        # A road the table does not know: no street is invented.
        ("0789", "0001", (None, None, None)),
        # A placeholder code from 9900 is no road, whatever the current addresses call it.
        ("9901", "0001", (None, None, None)),
    ],
)
def test_historical_address_gets_street_and_postcode_from_the_road_table(vejkod, husnr, forventet):
    reg = _register(history_addresses=(_historisk(vejkod, husnr),), streets=_VEJE)
    historisk = contribution_from_register(reg, current_cpr=PNR).resource.address[0]
    assert historisk.use == "old"
    assert (historisk.line, historisk.postalCode, historisk.city) == forventet


@pytest.mark.parametrize(
    "adresse,forventet",
    [
        # The road code now names another road; the UUID names the address itself.
        (
            {"vejnavn": "Gammel Vej", "postnr": "5200", "postdistrikt": "Odense V"},
            (["Gammel Vej 3 1 tv"], "5200", "Odense V"),
        ),
        # The residents of the UUID do not agree on a street: the road code decides.
        (
            {"vejnavn": None, "postnr": "5200", "postdistrikt": "Odense V"},
            (["Ny Vej 3 1 tv"], "5000", "Odense C"),
        ),
    ],
)
def test_historical_address_takes_its_uuid_before_the_road_code(adresse, forventet):
    reg = _register(
        history_addresses=(_historisk("0456", "0003"),),
        streets=_VEJE,
        addresses_by_uuid={"u-1": adresse},
    )
    historisk = contribution_from_register(reg, current_cpr=PNR).resource.address[0]
    assert (historisk.line, historisk.postalCode, historisk.city) == forventet


# ------------------------------------------------------------------ protection


def _beskyttelse(*rows):
    return _ext(
        contribution_from_register(_register(protections=rows), current_cpr=PNR).resource,
        EXTENSION_ADDRESS_PROTECTION,
    ).valueBoolean


def _0001(start="", slet=""):
    return {
        "pnr": PNR,
        "beskyttype": "0001",
        "start_dt_beskyttelse": start,
        "slet_dt_beskyttelse": slet,
    }


def test_address_protection_only_type_0001():
    assert _beskyttelse() is False
    assert _beskyttelse({"pnr": PNR, "beskyttype": "0002", "slet_dt_beskyttelse": ""}) is False
    assert _beskyttelse(_0001()) is True


def test_address_protection_is_decided_on_the_day():
    from datetime import date

    from DSA.FHIR.Patient.patient_cpr_contribution import _address_protected

    reg = _register(protections=(_0001(start="2026-01-01", slet="2026-10-01"),))
    assert _address_protected(reg, idag=date(2026, 9, 30)) is True
    assert _address_protected(reg, idag=date(2026, 10, 1)) is False
    assert _address_protected(reg, idag=date(2025, 12, 31)) is False


# ------------------------------------------------------------------ through the builder


def _epj_row():
    return {
        "PATIENT_ID": "P1",
        "CPR": PNR,
        "FORNAVNE": "Gammel",
        "EFTERNAVN": "Navn",
        "KOEN_KODE": "M",
        "FOEDSELSDATO": "1979-12-31",
        "VEJ": "Epjvej 1",
        "POSTNR": "6000",
        "STEDNAVN": "Kolding",
        "KOMMUNEKODE": "0621",
        "LAEGENAVN": "Læge Lægesen",
        "LAEGENUMMER": "123456",
        "PERSON_STATUSKODE": "PAS_ks.ur.CPRStatus.90",
        "HAR_ADRESSEBESKYTTELSE": "1",
        "PERSON_DISTRIKTKODE": "D1",
        "SLETTET": "0",
    }


def test_register_wins_its_fields_and_epj_keeps_its_own():
    (epj,) = contributions_from_ifdb([{**_epj_row(), "HAR_ADRESSEBESKYTTELSE": "0"}], MagicMock())
    reg = contribution_from_register(
        _register(protections=()), current_cpr=PNR, historical_cprs=[PNR_OLD]
    )
    p = build([epj, reg])
    assert p.name[0].family == "Testesen" and p.gender == "female"
    assert str(p.birthDate) == "1980-01-01"
    assert p.active is True and p.deceasedBoolean is False  # EPJ's 90 loses to the register
    assert len(p.address) == 3 and p.address[-1].postalCode == "5000"
    assert _ext(p, EXTENSION_ADDRESS_PROTECTION).valueBoolean is False
    assert _ids(p, SYSTEM_CPR) == [(PNR, None), (PNR_OLD, USE_OLD)]
    assert _ids(p, SYSTEM_IFDB_PATIENT_ID) == [("P1", None)]
    assert p.generalPractitioner[0].display == "Læge Lægesen"
    assert [t.code for t in p.meta.tag] == [SOURCE_CPR, SOURCE_IFDB]


def test_stub_and_register_give_the_registers_person_with_the_sources_tag():
    p = build(
        [
            stub_contribution(PNR, SOURCE_HAIBA),
            contribution_from_register(_register(protections=()), current_cpr=PNR),
        ]
    )
    assert p.name[0].family == "Testesen"
    assert [t.code for t in p.meta.tag] == [SOURCE_CPR, SOURCE_HAIBA]


# ------------------------------------------------------------------ the adapter


def test_register_person_takes_the_person_record_under_the_current_number_and_gathers_history():
    rows = RegisterRows(
        single={
            "person": {
                PNR: {"pnr": PNR, "status": "01"},
                PNR_OLD: {"pnr": PNR_OLD, "status": "60"},
            },
            "name": {PNR_OLD: {"pnr": PNR_OLD, "fornvn": "Kun under gammelt"}},
        },
        multi={
            "history_addresses": {
                PNR: [{"pnr": PNR, "tilflydto": "2"}],
                PNR_OLD: [{"pnr": PNR_OLD, "tilflydto": "1"}],
            },
            "protections": {},
        },
    )
    reg = register_person(rows, (PNR, PNR_OLD))
    assert reg.person["status"] == "01"
    assert reg.name["fornvn"] == "Kun under gammelt"  # single row: fall back to another number
    assert [r["tilflydto"] for r in reg.history_addresses] == ["2", "1"]
    assert reg.protections == () and reg.address is None


def test_a_previous_numbers_address_does_not_become_the_persons_current():
    rows = RegisterRows(
        single={
            "person": {PNR: {"pnr": PNR, "status": "30"}},
            "address": {PNR_OLD: {"pnr": PNR_OLD, "komkod": "0621"}},
            "plain_address": {PNR_OLD: {"pnr": PNR_OLD, "standardadr": "Gammelvej 1"}},
        },
    )
    reg = register_person(rows, (PNR, PNR_OLD))
    assert reg.address is None and reg.plain_address is None


def test_historical_address_without_end_date_is_omitted_and_counted():
    modul.ufortolkede_vaerdier()
    reg = _register(
        history_addresses=(
            {
                "pnr": PNR,
                "annkor": "",
                "komkod": "0621",
                "tilflydto": "199001010000",
                "fraflydto": "000000000000",
                "adresse_uuid": "",
            },
        )
    )
    p = build([contribution_from_register(reg, current_cpr=PNR)])
    assert [a.use for a in p.address] == ["home"]
    assert modul.ufortolkede_vaerdier() == {"historisk_adresse_uden_slut": 1}


def test_register_person_without_person_record_is_no_register_person():
    assert register_person(RegisterRows(), (PNR,)) is None
    assert (
        register_person(RegisterRows(single={"person": {PNR_OLD: {"pnr": PNR_OLD}}}), (PNR,))
        is None
    )
    assert (
        register_person(
            RegisterRows(single={"person": {PNR_OLD: {"pnr": PNR_OLD}}}), (PNR, PNR_OLD)
        )
        is not None
    )


def test_fetch_register_rows_reads_each_table_on_pnr_without_deleted(monkeypatch):
    kald = []

    def _fetch(ids, *, table, columns, where_column, mssql, include_deleted=False, **_):
        kald.append((table, tuple(columns), where_column, include_deleted, tuple(ids)))
        return (
            [{"pnr": PNR, **{c: "x" for c in columns if c != "pnr"}}] if "023" not in table else []
        )

    monkeypatch.setattr(modul, "chunked_in_fetch", _fetch)
    rows = fetch_register_rows(object(), [PNR, " ", None, PNR])
    paa_pnr = [k for k in kald if k[0] not in (modul.ADDRESS_TABLE, modul.ROAD_TABLE)]
    assert {k[0] for k in paa_pnr} == {t for t, _ in REGISTER_TABLES.values()}
    assert all(k[2] == "pnr" and k[3] is False and k[4] == (PNR,) for k in paa_pnr)
    assert rows.single["person"][PNR]["status"] == "x"
    assert rows.multi["history_addresses"] == {}


def test_fetch_register_rows_looks_up_the_uuid_first_and_the_road_only_without_a_street(
    monkeypatch,
):
    kald = {}

    def _fetch(ids, *, table, columns, where_column, mssql, include_deleted=False, **_):
        if table == modul.ADDRESS_TABLE:
            kald[table] = (where_column, include_deleted, sorted(ids))
            return [
                {"adresse_uuid": "aaaa-1", "vejnavn": "Gammel Vej"},
                {"adresse_uuid": "bbbb-2", "vejnavn": None},
            ]
        if table == modul.ROAD_TABLE:
            kald[table] = (where_column, include_deleted, sorted(ids))
            return [{"noegle": "04610456", "vejnavn": "Ny Vej"}]
        if "023" in table:
            return [
                {
                    "pnr": PNR,
                    "komkod": "461",
                    "vejkod": "123",
                    "husnr": "1",
                    "adresse_uuid": " AAAA-1",
                },
                {
                    "pnr": PNR,
                    "komkod": "461",
                    "vejkod": "456",
                    "husnr": " 12a",
                    "adresse_uuid": "BBBB-2",
                },
                {"pnr": PNR, "komkod": "0000", "vejkod": "0000", "husnr": "1", "adresse_uuid": ""},
            ]
        return []

    monkeypatch.setattr(modul, "chunked_in_fetch", _fetch)
    monkeypatch.setattr(modul, "lookup_tables_filled", lambda mssql: True)
    rows = fetch_register_rows(object(), [PNR])
    # Neither table has a soft-delete column.
    assert kald[modul.ADDRESS_TABLE] == ("adresse_uuid", True, ["aaaa-1", "bbbb-2"])
    assert kald[modul.ROAD_TABLE] == ("noegle", True, ["04610456", "0461045612A"])
    assert rows.addresses_by_uuid["aaaa-1"]["vejnavn"] == "Gammel Vej"
    assert rows.streets["04610456"]["vejnavn"] == "Ny Vej"


def test_fetch_register_rows_fails_while_the_lookup_tables_are_missing_or_empty(monkeypatch):
    """A failed run keeps its checkpoint, so its persons are built once the tables are filled."""

    def _fetch(ids, *, table, columns, where_column, mssql, include_deleted=False, **_):
        if table in (modul.ADDRESS_TABLE, modul.ROAD_TABLE):
            pytest.fail(f"{table} read before it is filled")
        if "023" in table:
            return [{"pnr": PNR, "komkod": "461", "vejkod": "123", "adresse_uuid": "a-1"}]
        return []

    monkeypatch.setattr(modul, "chunked_in_fetch", _fetch)
    monkeypatch.setattr(modul, "lookup_tables_filled", lambda mssql: False)
    with pytest.raises(RuntimeError, match="missing or empty"):
        fetch_register_rows(object(), [PNR])


@pytest.mark.parametrize(
    "tables_exist,unpublished,register_exists",
    [(False, False, True), (True, True, True), (True, False, False)],
)
def test_the_lookup_asset_skips_instead_of_failing(
    monkeypatch, tables_exist, unpublished, register_exists
):
    """Without its tables, a register, or during an unarchived delivery, the asset must not fail."""
    import dagster as dg
    from DSA.SQL.ref import cpr_vejadresse as ref
    from DSI.csv_files.cpr_publication import UnpublishedCPRDelivery

    @contextmanager
    def _published(mssql):
        if unpublished:
            raise UnpublishedCPRDelivery("pending")
        yield register_exists

    monkeypatch.setattr(ref, "lookup_tables_exist", lambda mssql: tables_exist)
    monkeypatch.setattr(ref, "published_cpr", _published)
    monkeypatch.setattr(ref, "_refresh", lambda *a: pytest.fail("refreshed"))
    result = ref.ref_cpr_vejadresse(context=dg.build_asset_context(), mssql_target_staging=None)
    assert result.metadata["skipped"]


def test_full_infrastructure_fills_the_address_lookups_after_creating_them():
    """The run whose migration resets the Patient checkpoint fills the lookups, after their DDL."""
    from definitions import defs

    job = next(j for j in defs.jobs if j.name.startswith("full_infrastructure_setup"))
    keys = {
        k.to_user_string() for k in defs.resolve_job_def(job.name).asset_layer.executable_asset_keys
    }
    assert any(k.startswith("ref_cpr_vejadresse") for k in keys)
    graph = defs.resolve_asset_graph()
    lookup = next(
        k for k in graph.get_all_asset_keys() if k.to_user_string().startswith("ref_cpr_vejadresse")
    )
    parents = {p.to_user_string() for p in graph.get(lookup).parent_keys}
    assert any(p.startswith("staging_infra_ref") for p in parents)
    assert any(p.startswith("staging_infra_source_cpr") for p in parents)


def test_fetch_register_rows_without_numbers_does_not_hit_the_database(monkeypatch):
    monkeypatch.setattr(modul, "chunked_in_fetch", lambda *a, **k: pytest.fail("called"))
    assert fetch_register_rows(object(), []).single == {}


def test_open_register_holds_the_publication_lock_and_answers_membership(monkeypatch):
    hændelser = []

    @contextmanager
    def _published(db):
        hændelser.append("åben")
        yield True
        hændelser.append("lukket")

    monkeypatch.setattr(modul, "published_cpr", _published)
    monkeypatch.setattr(modul, "register_members", lambda mssql, cprs: {PNR} & set(cprs))
    monkeypatch.setattr(
        modul,
        "fetch_register_rows",
        lambda mssql, cprs: RegisterRows(single={"person": {PNR: {"pnr": PNR, "status": "01"}}}),
    )
    with modul.open_register(object()) as register:
        assert register.available is True
        assert register.members({PNR, PNR_OLD}) == {PNR}
        person = Person(key=PNR, cprs=(PNR,), epj_ids=(), rows=(), fhir_id=None)
        uden = Person(key="epj:P9", cprs=(), epj_ids=("P9",), rows=(), fhir_id=None)
        found = register.persons([person, uden])
        assert set(found) == {PNR} and found[PNR].person["status"] == "01"
        assert hændelser == ["åben"]
    assert hændelser == ["åben", "lukket"]


def test_without_register_there_are_neither_members_nor_contributions(monkeypatch):
    @contextmanager
    def _published(db):
        yield False

    monkeypatch.setattr(modul, "published_cpr", _published)
    monkeypatch.setattr(modul, "register_members", lambda *a, **k: pytest.fail("read"))
    with modul.open_register(object()) as register:
        assert register.available is False
        assert register.members({PNR}) == set()
        assert (
            register.persons([Person(key=PNR, cprs=(PNR,), epj_ids=(), rows=(), fhir_id=None)])
            == {}
        )


# ------------------------------------------------------------------ the contract with the DDL

DDL_DIR = Path(__file__).resolve().parents[2] / "infrastructure" / "ddl" / "sources" / "cpr"


def test_every_column_the_contribution_reads_exists_in_the_archive_ddl():
    ddl = "\n".join(p.read_text(encoding="utf-8") for p in sorted(DDL_DIR.glob("*.sql")))
    for table, columns in REGISTER_TABLES.values():
        navn = table.split(".", 1)[1]
        blok = re.search(rf"CREATE TABLE \[arc\]\.\[{navn}\] \((.*?)\n    \);", ddl, re.S)
        assert blok, table
        for column in columns:
            assert f"[{column}]" in blok.group(1), f"{table} is missing {column}"


def test_corrected_withdrawn_and_recoded_rows_are_not_periods():
    """K and A do not apply; Æ is the old coding of a period another row carries."""

    def _raekke(kode, start):
        return {
            "pnr": PNR,
            "annkor": kode,
            "komkod": "0461",
            "tilflydto": f"{start}010000",
            "fraflydto": f"{start}280000",
            "adresse_uuid": f"u-{kode}",
        }

    p = contribution_from_register(
        _register(
            history_addresses=(
                _raekke("", "200402"),
                _raekke("Æ", "200502"),
                _raekke("K", "200602"),
                _raekke("A", "200702"),
                _raekke("æ", "200802"),
            )
        ),
        current_cpr=PNR,
    ).resource
    starter = sorted(str(a.period.start) for a in p.address if a.use == "old")
    assert starter == ["2004-02-01"]


def test_values_that_cannot_be_interpreted_are_counted_per_field():
    """An unknown code or an invalid date does not disappear silently."""
    from DSA.FHIR.Patient.patient_cpr_contribution import ufortolkede_vaerdier

    ufortolkede_vaerdier()
    reg = _register(marital={"pnr": PNR, "civst": "?"}, history_addresses=())
    reg.person["koen"] = "X"
    reg.person["foed_dt"] = "1980-13-45"
    contribution_from_register(reg, current_cpr=PNR)
    assert ufortolkede_vaerdier() == {"civilstand": 1, "koen": 1, "dato": 1}
    assert ufortolkede_vaerdier() == {}


def test_a_historical_address_without_street_and_an_unreadable_spouse_number_are_counted():
    from DSA.FHIR.Patient.patient_cpr_contribution import ufortolkede_vaerdier

    ufortolkede_vaerdier()
    reg = _register(
        history_addresses=(_historisk("0789", "0001"),),
        marital={"pnr": PNR, "civst": "G", "aegtepnr": "12345"},
    )
    contribution_from_register(reg, current_cpr=PNR)
    assert ufortolkede_vaerdier() == {"historisk_adresse_uden_vej": 1, "aegtefaelle_cpr": 1}


def test_zero_dates_and_dead_are_not_counted_as_uninterpreted():
    from DSA.FHIR.Patient.patient_cpr_contribution import ufortolkede_vaerdier

    ufortolkede_vaerdier()
    reg = _register(marital={"pnr": PNR, "civst": "D"}, history_addresses=())
    reg.person["foed_dt"] = "0000-00-00"
    contribution_from_register(reg, current_cpr=PNR)
    assert ufortolkede_vaerdier() == {}


def test_update_date_is_the_latest_delivery_across_the_rows():
    reg = _register(
        person={"pnr": PNR, "status": "01", "koen": "K", "leverance_dato": date(2026, 6, 9)},
        marital={"pnr": PNR, "civst": "G", "leverance_dato": date(2026, 9, 29)},
        history_addresses=(
            {
                "pnr": PNR,
                "annkor": "",
                "tilflydto": "200001010000",
                "leverance_dato": date(2026, 8, 3),
            },
        ),
    )
    p = contribution_from_register(reg, current_cpr=PNR, historical_cprs=[]).resource
    assert _ext(p, EXTENSION_CPR_UPDATED).valueDate.isoformat() == "2026-09-29"


def test_without_delivery_date_no_update_date_is_asserted():
    p = contribution_from_register(_register(), current_cpr=PNR, historical_cprs=[]).resource
    assert _ext(p, EXTENSION_CPR_UPDATED) is None


# ------------------------------------------------------------------ status, spouse and parish


def _person_status(patient) -> dict:
    ext = _ext(patient, EXTENSION_PERSON_STATUS)
    return {e.url: e.valueString or e.valueDate for e in ext.extension} if ext else {}


def test_inactive_status_carries_the_date_it_took_effect():
    reg = _register(person={"pnr": PNR, "status": "90", "statushaenstart": "202403150000"})
    patient = contribution_from_register(reg, current_cpr=PNR).resource
    assert _person_status(patient) == {"code": "90", "date": date(2024, 3, 15)}


def test_status_without_a_date_is_the_code_alone_and_an_unknown_status_is_not_asserted():
    levende = contribution_from_register(_register(), current_cpr=PNR).resource
    assert _person_status(levende) == {"code": "01"}
    ukendt = _register(person={"pnr": PNR, "status": "42", "statushaenstart": "202401010000"})
    assert (
        _ext(contribution_from_register(ukendt, current_cpr=PNR).resource, EXTENSION_PERSON_STATUS)
        is None
    )


@pytest.mark.parametrize(
    "civst,forventet",
    [("G", PNR_MOR), ("P", PNR_MOR), ("F", None), ("E", None), ("O", None), ("U", None)],
)
def test_spouse_only_while_married_or_in_a_registered_partnership(civst, forventet):
    reg = _register(marital={"pnr": PNR, "civst": civst, "aegtepnr": PNR_MOR})
    ext = _ext(
        contribution_from_register(reg, current_cpr=PNR).resource, EXTENSION_SPOUSE_IDENTIFIER
    )
    assert (ext.valueIdentifier.value if ext else None) == forventet


def _parishes(patient) -> list[tuple[str, str | None]]:
    return [
        (
            a.use,
            next(
                (
                    e.valueCodeableConcept.coding[0].code
                    for e in a.extension or []
                    if e.url == EXTENSION_ADDRESS_PARISH
                ),
                None,
            ),
        )
        for a in patient.address or []
    ]


def test_parish_is_on_the_current_address_only():
    reg = _register(parish={"pnr": PNR, "sognekode": "7012", "sognenvn": "Sct. Hans"})
    patient = contribution_from_register(reg, current_cpr=PNR).resource
    assert _parishes(patient) == [("old", None), ("old", None), ("home", "7012")]


def test_zero_parish_code_is_not_asserted():
    reg = _register(parish={"pnr": PNR, "sognekode": "0000", "sognenvn": ""})
    assert _parishes(contribution_from_register(reg, current_cpr=PNR).resource)[-1] == (
        "home",
        None,
    )


def test_a_previous_numbers_parish_does_not_become_the_persons():
    rows = RegisterRows(
        single={
            "person": {PNR: {"pnr": PNR, "status": "01"}},
            "parish": {PNR_OLD: {"pnr": PNR_OLD, "sognekode": "7012"}},
        },
    )
    assert register_person(rows, (PNR, PNR_OLD)).parish is None


def test_the_spouse_leaves_the_patient_and_is_handed_over_unless_protected():
    reg = _register(marital={"pnr": PNR, "civst": "G", "aegtepnr": PNR_MOR})
    aaben = build_with_periods(
        [contribution_from_register(replace(reg, protections=()), current_cpr=PNR)]
    )
    assert aaben.spouse_cpr == PNR_MOR
    assert _ext(aaben.patient, EXTENSION_SPOUSE_IDENTIFIER) is None
    beskyttet = build_with_periods([contribution_from_register(reg, current_cpr=PNR)])
    assert beskyttet.spouse_cpr is None
    assert _ext(beskyttet.patient, EXTENSION_SPOUSE_IDENTIFIER) is None


def test_residence_parish_is_lifted_onto_patient_and_left_out_under_protection():
    reg = _register(parish={"pnr": PNR, "sognekode": "7012", "sognenvn": "Sct. Hans"})
    aaben = build([contribution_from_register(replace(reg, protections=()), current_cpr=PNR)])
    ext = _ext(aaben, EXTENSION_RESIDENCE_PARISH)
    assert (
        ext.valueCodeableConcept.coding[0].code,
        ext.valueCodeableConcept.coding[0].display,
    ) == (
        "7012",
        "Sct. Hans",
    )
    beskyttet = build([contribution_from_register(reg, current_cpr=PNR)])
    assert _ext(beskyttet, EXTENSION_RESIDENCE_PARISH) is None
    assert _parishes(beskyttet) == [("home", None)]
