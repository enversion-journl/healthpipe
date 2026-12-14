# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Convention guards over every DDL and migration file: closed blocks, fenced ALTERs."""

import re
from pathlib import Path


def test_hver_ddl_batch_lukker_sine_blokke():
    """En fjernet linje maa ikke efterlade en uafsluttet BEGIN-blok.

    SQL Server melder kun «Incorrect syntax near», og fejlen dukker foerst op,
    naar infrastrukturtrinet koerer mod en database. Optaellingen foelger T-SQL:
    BEGIN, BEGIN TRY/CATCH og CASE aabner en blok, END lukker en. BEGIN
    TRANSACTION aabner ingen.
    """

    etl = Path(__file__).resolve().parents[2]
    aabner = re.compile(r"\b(BEGIN|CASE|END)\b(?:\s+(TRY|CATCH|TRANSACTION|TRAN))?", re.I)
    ddl = etl / "infrastructure/ddl"
    for sti in sorted([*(ddl / "tables").rglob("*.sql"), *(ddl / "sources").rglob("*.sql")]):
        tekst = sti.read_text(encoding="utf-8")
        for nr, batch in enumerate(re.split(r"(?mi)^\s*GO\s*$", tekst), start=1):
            # Kommentarer, klammer-identifikatorer (en kolonne hedder [end]) og
            # strenglitteraler maa ikke taelle med som noegleord.
            uden_kommentar = re.sub(r"--[^\n]*", "", batch)
            uden_kommentar = re.sub(r"\[[^\]]*\]", "", uden_kommentar)
            uden_kommentar = re.sub(r"N?'(?:[^']|'')*'", "", uden_kommentar)
            dybde = 0
            for nøgleord, efterled in aabner.findall(uden_kommentar):
                nøgleord, efterled = nøgleord.upper(), (efterled or "").upper()
                if nøgleord == "END":
                    dybde -= 1
                elif nøgleord == "CASE" or efterled in ("", "TRY", "CATCH"):
                    dybde += 1
            assert dybde == 0, f"{sti.name} batch {nr}: blokdybde {dybde}, ikke 0"


def test_alter_paa_en_omdoebt_tabel_er_hegnet_af_object_id():
    """COL_LENGTH paa en tabel, der ikke findes, giver NULL — ikke en fejl.

    En migration, der omdoeber en tabel, sorterer maaske foer en migration, der
    tilfoejer en kolonne til den under sit gamle navn. En ren COL_LENGTH-vagt
    slipper saa ALTER TABLE igennem mod et navn, der er vaek, og foerste
    udrulning til et miljoe, hvor omdoebningen er koert, fejler. Enhver ALTER
    mod et navn, en migration omdoeber, skal derfor vaere hegnet af OBJECT_ID.
    """

    mappe = Path(__file__).resolve().parents[2] / "infrastructure/ddl/migrations"
    filer = sorted(mappe.glob("*.sql"))
    tekster = {sti.name: sti.read_text(encoding="utf-8") for sti in filer}

    omdoebte: set[str] = set()
    for tekst in tekster.values():
        for gammelt, nyt in re.findall(
            r"sp_rename\s+'(?:fhir|dbo)\.(\w+)'\s*,\s*'(\w+)'\s*(?:;|$)", tekst, re.M
        ):
            omdoebte.update({gammelt, nyt})

    assert omdoebte, "ingen sp_rename fundet — testen rammer forbi"

    uhegnede: list[str] = []
    altre = 0
    for navn, tekst in tekster.items():
        for blok in re.split(r"(?mi)^\s*GO\s*$", tekst):
            for tabel in re.findall(r"ALTER TABLE \[?(?:fhir|dbo)\]?\.\[?(\w+)\]?", blok):
                if tabel not in omdoebte:
                    continue
                altre += 1
                if not re.search(rf"OBJECT_ID\(N'\[?fhir\]?\.\[?{tabel}\]?'", blok):
                    uhegnede.append(f"{navn}: ALTER TABLE {tabel}")

    assert altre, "ingen ALTER TABLE mod en omdoebt tabel fundet — testen rammer forbi"

    assert not uhegnede, (
        "ALTER mod en omdoebt tabel uden OBJECT_ID-vagt — vaelter foerste "
        f"udrulning til et miljoe hvor omdoebningen er koert: {uhegnede}"
    )
