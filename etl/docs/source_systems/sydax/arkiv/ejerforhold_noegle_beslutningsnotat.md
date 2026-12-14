<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om ejerforholdenes nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.Ejerforhold` er opslagstabellen for ejerforhold: koden `E1` og teksten `E1Tekst`. Den
arkiveres i `arc.sydax_ejerforhold` og hentes fuldt hver kørsel. `EjerforholdId` er RDW's
surrogatnøgle. Kontoplanens staging finder ejerforholdet på det `EjerforholdId`, kontoens kobling
peger på, og vælger den aktuelle version af koden (se
[finanskonto_ejerforhold_noegle_beslutningsnotat.md](finanskonto_ejerforhold_noegle_beslutningsnotat.md)).

## Målt

- Tabellen er statisk: RDW har ikke skrevet den om, siden den blev oprettet.
- Den har fire koder.
- `EjerforholdId` er en sammenhængende blok med ét id pr. kode. RDW har ikke genindlæst tabellen
  med nye id'er.

## Beslutning

**Arkivets nøgle er `(Kildesystem, E1, StartDateTime)`.** `E1` er forretningskoden. `EjerforholdId`
bevares som almindelig kolonne og bærer opslaget fra kontoens kobling. Står samme kode to gange
med samme `StartDateTime`, fejler arkivets MERGE; den ene række overskriver ikke den anden.
Begynder RDW at genindlæse tabellen, måles `EjerforholdId` igen (regel 5).
