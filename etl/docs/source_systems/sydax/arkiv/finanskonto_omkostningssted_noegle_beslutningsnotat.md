<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om konto-linkets nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.FinanskontoOmkostningssted`, konto-linket, kobler en finanskonto til et omkostningssted.
Det arkiveres i `arc.sydax_finanskonto_omkostningssted` med merge-nøglen
`(Kildesystem, FinanskontoOmkostningsstedid, StartDateTime)`. `FinanskontoOmkostningsstedid` er
RDW's surrogatnøgle. Staging finder kontoens link på `FinanskontoId` og omkostningsstedet i
`arc.sydax_omkostningssted_hierarki` ved at matche linkets `Omkostningsstedid` med
`max_OmkostningsstedId`, id'et på det dybeste omkostningssted i hierarkiets sti.

## Målt

- RDW opdaterer tabellen løbende.
- `FinanskontoOmkostningsstedid` byttede aldrig og stod aldrig to gange.
- Linkets `Omkostningsstedid` peger på én version af et omkostningssted i
  `Finans.Omkostningssted`. Dér er `OmkostningsstedId` stabil: Samme id pegede hver nat på samme
  `RECID` og samme nummer. `RECID` er derimod ikke unik, fordi et omkostningssted kan have flere
  versioner.
- Får et omkostningssted en ny version, får versionen et nyt `OmkostningsstedId`, og hierarkiet
  skifter til det nye id. Et link, der stadig peger på den gamle versions id, matcher derefter
  intet omkostningssted i hierarkiet.

## Beslutning

**`FinanskontoOmkostningsstedid` bærer arkivets nøgle.** Begynder RDW at genindlæse tabellen,
måles den igen (regel 5 i [README.md](README.md)).
