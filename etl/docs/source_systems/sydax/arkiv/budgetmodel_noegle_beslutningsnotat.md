<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om budgetmodellens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.Budgetmodel` arkiveres i `arc.sydax_budgetmodel` med merge-nøglen
`(Kildesystem, BudgetmodelId, StartDateTime)`. `BudgetmodelId` er RDW's surrogatnøgle, og
AX-nøglen er `ref_BudgetmodelId`. `pre_stg_Budget_sydax` joiner budgetposterne til deres model på
`BudgetmodelId`. Budgetegenskabernes clean code bruger `ref_BudgetmodelId`.

## Målt

Målt mod arkivet (afsnittet "Tjek mod arkivet" i [README.md](README.md)):

- RDW opdaterer tabellen løbende og har ikke genindlæst den fuldt: Rækkernes `RdwTs` er spredt over
  år.
- Ingen budgetmodel har haft mere end ét `BudgetmodelId` i arkivet. Der er lige så mange id'er som
  `ref_BudgetmodelId`.

## Beslutning

**`BudgetmodelId` bærer arkivets nøgle og joinet fra budgetposterne.** Begynder RDW at genindlæse
hele tabellen, måles `BudgetmodelId` igen (regel 5).

Skulle `BudgetmodelId` en dag skifte ved en genindlæsning, er det ikke nok at nøgle arkivet på
`ref_BudgetmodelId`. Budgetposten kender kun `BudgetmodelId`, så id'et skal oversættes til
`ref_BudgetmodelId` i samme forespørgsel mod kilden (regel 2).
