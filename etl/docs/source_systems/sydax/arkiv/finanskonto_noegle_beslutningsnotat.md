<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om finanskontoens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.Finanskonto` arkiveres i `arc.sydax_finanskonto` med merge-nøglen
`(Kildesystem, FinanskontoId, StartDateTime)`. `FinanskontoId` er RDW's surrogatnøgle, og
AX-nøglen er `ref_DIMENSIONATTRIBUTEVALUECOMBINATION_RECID`. Staging joiner finanskladdelinjer,
posteringer og budgetposter til kontoen og til konto-linket på `FinanskontoId`.

## Målt

- RDW opdaterer tabellen løbende.
- `FinanskontoId` byttede aldrig. Samme `FinanskontoId` pegede hver nat på samme kontonummer,
  samme AX-nøgle og samme indhold.
- `Kontonummer` er ikke en nøgle: Flere tusinde kontonumre har mere end ét `FinanskontoId`.

## Beslutning

**`FinanskontoId` bærer arkivets nøgle og de joins og nøgler, der bygger på kontoen.**
`Kontonummer` bruges ikke som nøgle. Begynder RDW at genindlæse tabellen, måles `FinanskontoId`
igen (regel 5 i [README.md](README.md)).
