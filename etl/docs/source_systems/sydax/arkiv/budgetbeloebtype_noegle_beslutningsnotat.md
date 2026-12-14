<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om budgetbeløbstypens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.BudgetbeløbType` er en lille opslagstabel uden AX-nøgle. Den arkiveres i
`arc.sydax_budgetbeloebtype` med merge-nøglen `(Kildesystem, BudgetbeløbTypeId, StartDateTime)`.
`BudgetbeløbTypeId` er RDW's surrogatnøgle. `pre_stg_Budget_sydax` joiner budgetpostens
`BeloebstypeId` til `BudgetbeløbTypeId`, og `BeloebstypeId` indgår i budgetegenskabernes clean
code. Et nyt id giver derfor også en ny clean code.

## Målt

Målt mod arkivet (afsnittet "Tjek mod arkivet" i [README.md](README.md)):

- Tabellen er statisk: RDW har ikke skrevet den om, siden den blev oprettet. Alle rækker har samme
  gamle `RdwTs`.
- Hver typetekst har ét `BudgetbeløbTypeId`.

## Beslutning

**`BudgetbeløbTypeId` bærer arkivets nøgle og joinet fra budgetposterne.** Begynder `RdwTs` at
flytte sig for hele tabellen, måles `BudgetbeløbTypeId` igen (regel 5). Tabellen har ingen
AX-nøgle, så typeteksten er den eneste anden kandidatnøgle.
