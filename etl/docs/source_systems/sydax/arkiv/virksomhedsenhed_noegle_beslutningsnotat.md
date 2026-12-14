<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om virksomhedsenhedernes nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.Virksomhedsenhed` har én række pr. version af en virksomhedsenhed. Den arkiveres i
`arc.sydax_virksomhedsenhed` og hentes fuldt hver kørsel, fordi tabellen er lille. Kontoplanen
finder kontostrengens virksomhedsenhed ved at matche `Finanskonto.ve_RECID` med tabellens `RECID`
og vælger den aktuelle version.

## Målt

- RDW opdaterer tabellen løbende og genindlæser den ikke.
- `RECID` er AX-nøglen. Den er udfyldt i alle rækker, der er kun ét `Kildesystem`, og
  `(RECID, StartDateTime)` er unik.
- Samme `VirksomhedsenhedVærdi` har altid samme `RECID`. Versionerne adskilles af `StartDateTime`,
  de ligger i forlængelse af hinanden, og alle virksomhedsenheder har en aktuel version.
- `VirksomhedsenhedId` er en løbende identity: en ny version får et nyt id.
  `ref_DirPartyTableId` og `ref_DimensionAttributeValueId` skifter mellem versioner.
- Kontoens `ve_RECID` peger på `RECID`, ikke på `ref_RECID`, og finder en virksomhedsenhed for alle
  konti, der har et `ve_RECID`.
- Betegnelsen kan skifte mellem versioner og kan have efterstillede mellemrum. `AktivFra` og
  `AktivTil` er 1900-01-01, når AX ikke har en dato.
- Tabellens `E1` er tom for næsten alle enheder. Den er ikke kontoens ejerforhold.

## Beslutning

**Arkivets nøgle er `(Kildesystem, RECID, StartDateTime)`**, AX-nøglen med versionen, som i
`arc.sydax_afdeling`. `VirksomhedsenhedId` bevares som almindelig kolonne.
