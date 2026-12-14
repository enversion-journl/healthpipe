<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om den autoriserede grupperings nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.GrupperingAutoriseret` er opslagstabellen for autoriserede grupperinger (G1). Den arkiveres
i `arc.sydax_gruppering_autoriseret` med merge-nøglen `(Kildesystem, ref_RECID, StartDateTime)`.
`ref_RECID` er AX-nøglen. `G1Id` er RDW's surrogatnøgle og id'et på én version af grupperingen.
Kontoplanens staging finder grupperingen på det `G1Id`, `Finans.FinanskontoGrupperingAutoriseret`
peger på, og vælger grupperingens aktuelle version (se
[finanskonto_gruppering_autoriseret_noegle_beslutningsnotat.md](finanskonto_gruppering_autoriseret_noegle_beslutningsnotat.md)).

## Målt

Målt mod kilden (trin 1 i [README.md](README.md) og id'ernes spænd):

- RDW opdaterer tabellen løbende: Kun få rækker er skrevet seneste døgn, og den ældste `RdwTs`
  ligger år tilbage.
- `G1Id` er en sammenhængende blok med lige så mange id'er som rækker. RDW har ikke genindlæst
  tabellen med nye id'er.

## Beslutning

**Arkivets nøgle forbliver AX-nøglen `(Kildesystem, ref_RECID, StartDateTime)`, og `G1Id` bærer
opslaget fra koblingen.** Begynder RDW at genindlæse tabellen, måles `G1Id` igen (regel 5).
