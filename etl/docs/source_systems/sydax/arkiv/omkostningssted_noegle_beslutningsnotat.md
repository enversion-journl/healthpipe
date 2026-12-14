<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om omkostningsstedernes nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.Omkostningssted` har én række pr. version af et omkostningssted. Den arkiveres i
`arc.sydax_omkostningssted` og hentes fuldt hver kørsel, fordi tabellen er lille. Kontoplanen
finder kontoens eget omkostningssted ved at matche `Finanskonto.os_RECID` med tabellens `RECID`
og vælger den aktuelle version.

## Målt

- RDW opdaterer tabellen løbende.
- `RECID` er AX-nøglen. Den er udfyldt i alle rækker, der er kun ét `Kildesystem`, og
  `(RECID, StartDateTime)` er unik.
- Et omkostningssted kan have flere versioner. Samme `RECID` går igen i dem, adskilt af
  `StartDateTime`.
- `OmkostningsstedId` er stabil: samme id pegede hver nat på samme `RECID` og samme nummer. En
  ny version får et nyt `OmkostningsstedId`.
- Kontoens `os_RECID` finder et omkostningssted for alle konti, der har et `os_RECID`.

## Beslutning

**Arkivets nøgle er `(Kildesystem, RECID, StartDateTime)`**, AX-nøglen med versionen, som i
`arc.sydax_afdeling`. `OmkostningsstedId` bevares som almindelig kolonne. Hierarkiet
(`arc.sydax_omkostningssted_hierarki`) peger på den aktuelle versions `OmkostningsstedId` i sit
`max_OmkostningsstedId`; kontoplanen matcher dem i samme kørsel, efter at den aktuelle version er
valgt.
