<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om G1-koblingens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.FinanskontoGrupperingAutoriseret`, G1-koblingen, kobler en version af en hovedkonto
(`HovedkontoId`) til en autoriseret gruppering (`G1Id`). Begge er versions-id'er. Tabellen har
ingen AX-nøgle. Den arkiveres, som kilden har den, i
`arc.sydax_finanskonto_gruppering_autoriseret` og hentes fuldt hver kørsel.

Kontoplanens staging oversætter koblingens `HovedkontoId` til hovedkontoens AX-nøgle `ref_RECID`,
finder koblingens nyeste række pr. hovedkonto (`EndDateTime`, `StartDateTime`,
`FinanskontoGrupperingAutoriseretId`) og slår grupperingen op på dens `G1Id` (se
[hovedkonto_noegle_beslutningsnotat.md](hovedkonto_noegle_beslutningsnotat.md) og
[gruppering_autoriseret_noegle_beslutningsnotat.md](gruppering_autoriseret_noegle_beslutningsnotat.md)).
En kobling på en ældre version af hovedkontoen findes derfor også. Staging bruger kun rækker, hvis
`HovedkontoId` står i `arc.sydax_hovedkonto`.

## Målt

Målt mod kilden (trin 1 i [README.md](README.md) og id'ernes spænd):

- RDW opdaterer tabellen løbende: Kun få rækker er skrevet seneste døgn, og den ældste `RdwTs`
  ligger år tilbage.
- `FinanskontoGrupperingAutoriseretId` starter ved 1 og har kun få huller. RDW har ikke genindlæst
  tabellen med nye id'er.
- Ingen række kobler via `FinanskontoId`.
- Opslaget af G1-teksten gennem koblingen rammer langt de fleste konti med en hovedkonto. Opslag
  på koderne (G1, F1-F3, D1) er kun entydigt for et mindretal.
- `HovedkontoId` og `G1Id` er stabile (se
  [hovedkonto_noegle_beslutningsnotat.md](hovedkonto_noegle_beslutningsnotat.md) og
  [gruppering_autoriseret_noegle_beslutningsnotat.md](gruppering_autoriseret_noegle_beslutningsnotat.md)).

## Beslutning

**Arkivets nøgle er `(Kildesystem, FinanskontoGrupperingAutoriseretId, StartDateTime)`.** Tabellen
har ingen AX-nøgle, og surrogatnøglen er målt stabil (regel 1). `StartDateTime` er med som i
konto-linket (`FinanskontoOmkostningsstedid`). Begynder RDW at genindlæse tabellen, måles den igen
(regel 5).
