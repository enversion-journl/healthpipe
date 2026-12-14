<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om kreditorens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Kreditor.Kreditor` arkiveres i `arc.sydax_kreditor` med merge-nøglen
`(Kildesystem, KreditorId, StartDateTime)`. `KreditorId` er RDW's surrogatnøgle, og AX-nøglen er
`ref_VendtableId`. `pre_stg_Postering_sydax` finder en kreditortransaktions kreditor på
`KreditorId` og bruger id'et som kreditorens forretningsnøgle (`bk_kreditor_id`).

## Målt

- RDW opdaterer tabellen løbende.
- `KreditorId` byttede aldrig og følger AX-nøglen: Samme `ref_VendtableId` havde samme
  `KreditorId` hver nat.

## Beslutning

**`KreditorId` bærer arkivets nøgle og joinet fra kreditortransaktionen.** Fordi `KreditorId` er
stabil, finder en kreditortransaktion den rigtige kreditor, uanset hvilken nat transaktionen er
udtrukket. Begynder RDW at genindlæse tabellen, måles `KreditorId` igen (regel 5 i
[README.md](README.md)).
