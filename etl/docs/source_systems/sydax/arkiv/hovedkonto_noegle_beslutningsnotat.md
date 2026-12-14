<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om hovedkontoens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.Hovedkonto` arkiveres i `arc.sydax_hovedkonto` med merge-nøglen
`(Kildesystem, ref_RECID, StartDateTime)`. `ref_RECID` er AX-nøglen. `HovedkontoId` er RDW's
surrogatnøgle og id'et på én version af hovedkontoen. Både `Finans.FinanskontoHovedkonto` og
`Finans.FinanskontoGrupperingAutoriseret` peger på hovedkontoen med et `HovedkontoId`. Kontoplanens
staging oversætter begge koblingers id til hovedkontoens AX-nøgle `ref_RECID`, så en kobling på en
ældre version stadig finder den aktuelle version (se
[../kontoplan_beslutningsnotat.md](../kontoplan_beslutningsnotat.md)).

## Målt

Målt mod kilden (trin 1 i [README.md](README.md) og id'ernes spænd):

- RDW opdaterer tabellen løbende: Kun få rækker er skrevet seneste døgn, og den ældste `RdwTs`
  ligger år tilbage.
- `HovedkontoId` er tæt fra 1 og op til antallet af rækker. RDW har ikke genindlæst tabellen med
  nye id'er.

## Beslutning

**Arkivets nøgle forbliver AX-nøglen `(Kildesystem, ref_RECID, StartDateTime)`, og `HovedkontoId`
bærer opslagene fra koblingerne.** Begynder RDW at genindlæse tabellen, måles `HovedkontoId` igen
(regel 5).

Skulle `HovedkontoId` en dag skifte ved en genindlæsning, kender koblingerne kun det gamle id. Så
skal udtrækket oversætte id'et til `ref_RECID` i samme forespørgsel mod kilden (regel 2).
