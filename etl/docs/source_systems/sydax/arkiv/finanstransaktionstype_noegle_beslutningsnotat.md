<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om finanstransaktionstypens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.Finanstransaktionstype` er en lille opslagstabel uden AX-nøgle. Den arkiveres i
`arc.sydax_finanstransaktionstype` med merge-nøglen
`(Kildesystem, FinanstransaktionstypeId, StartDateTime)`. `FinanstransaktionstypeId` er RDW's
surrogatnøgle. `pre_stg_Finanskladdelinje_sydax` slår kladdelinjens transaktionstype op på
`FinanstransaktionstypeId` alene.

## Målt

Målt mod arkivet (afsnittet "Tjek mod arkivet" i [README.md](README.md)):

- Tabellen er statisk: RDW har ikke skrevet den om, siden den blev oprettet.
- Tabellen har rækker fra to kildesystemer. Hvert kildesystem blev indlæst for sig med sin egen
  id-serie, og serierne overlapper ikke.
- `Transaktionstypenummer` er kun unikt pr. `Kildesystem`. Mange numre findes i begge
  kildesystemer med hver sit `FinanstransaktionstypeId`, og teksten til samme nummer kan være
  forskellig. Inden for ét kildesystem har hvert nummer ét id. Det er altså ikke nye id'er fra en
  genindlæsning.

## Beslutning

**`(Kildesystem, FinanstransaktionstypeId, StartDateTime)` er arkivets nøgle.
`Transaktionstypenummer` er kun en nøgle sammen med `Kildesystem`.** Opslaget fra kladdelinjen
rammer typen fra linjens eget kildesystem, fordi de to id-serier ikke overlapper. Begynder `RdwTs`
at flytte sig for hele tabellen, måles `FinanstransaktionstypeId` igen (regel 5).
