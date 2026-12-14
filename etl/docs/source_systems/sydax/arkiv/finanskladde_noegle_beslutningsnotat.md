<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om finanskladdens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.Finanskladde` arkiveres i `arc.sydax_finanskladde` med merge-nøglen
`(Kildesystem, FinanskladdeId, StartDateTime)`. `FinanskladdeId` er RDW's surrogatnøgle, og
AX-nøglen er `ref_LedgerjournaltableId`. `pre_stg_Finanskladdelinje_sydax` joiner linjerne til
deres kladde på `FinanskladdeId`.

## Målt

- RDW opdaterer tabellen løbende.
- `FinanskladdeId` byttede aldrig og følger AX-nøglen.
- `Kladdenummer` er ikke en nøgle: AX genbruger kladdenumre til nye kladder, så samme nummer kan
  høre til en anden kladde fra den ene nat til den næste.

## Beslutning

**`FinanskladdeId` bærer arkivets nøgle og joinet fra kladdelinjerne. `Kladdenummer` bruges ikke
som nøgle.** Begynder RDW at genindlæse tabellen, måles `FinanskladdeId` igen (regel 5 i
[README.md](README.md)).
