<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om omkostningsstedshierarkiets nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.OmkostningsstedHierarki` har én række pr. **sti**: enhederne fra niveau 1 ned til stiens
dybeste enhed, **bladet**. Bladet er et omkostningssted, en afdeling eller en virksomhedsenhed.
`OmkostningsstedHierarkiId` er RDW's surrogatnøgle. Tabellen arkiveres i
`arc.sydax_omkostningssted_hierarki`. Staging finder en kontos omkostningssted ved at matche
konto-linkets `Omkostningsstedid` med `max_OmkostningsstedId`, id'et på stiens dybeste
omkostningssted.

## Målt

- RDW genindlæser hele tabellen hver nat. `RunId` er 0 i alle rækker, så genindlæsningen ses kun
  på `RdwTs`.
- `OmkostningsstedHierarkiId` er en stilling. Id'erne går tæt fra 1 til antallet af stier, og ca.
  halvdelen af stierne skifter id hver nat.
- Bladet er stabilt. `max_OmkostningsstedId` byttede aldrig og er unikt blandt stierne. Det findes
  altid i `Finans.Omkostningssted` og peger aldrig på en lukket version.
- Ca. 2 % af stierne har intet omkostningssted, fordi de ender i en afdeling eller en
  virksomhedsenhed. På dem er `max_OmkostningsstedId` NULL. Id'erne på de afdelinger og
  virksomhedsenheder, der er blad på disse stier, er stabile.
- Enkelte afdelinger står som blad på to stier, der er ens bortset fra
  `OmkostningsstedHierarkiId`.
- `HierarkiId` gør ikke bladet mere unikt, og `StartDateTime` er 1900-01-01 på alle rækker.
- Får et omkostningssted en ny version, skifter bladet til den nye versions `OmkostningsstedId`.

## Beslutning

**Arkivets nøgle bygges på stiens blad, ikke på `OmkostningsstedHierarkiId`.**

1. Udtrækket afleder `blad_noegle` af stiens dybeste niveau med et nummer: enhedstypen og det
   typede id på niveauet, fx `os_123` eller `af_4270`. Typerne er `je` (juridisk enhed, kun
   niveau 1), `ve` (virksomhedsenhed), `af` (afdeling) og `os` (omkostningssted). Står flere typede
   id'er på samme niveau, vælges i den rækkefølge. På stier, der ender i et omkostningssted, er
   id'et `osId` på bladets niveau, som målingen viste er det samme som `max_OmkostningsstedId`.
2. Merge-nøglen er `(Kildesystem, blad_noegle, StartDateTime)`. Har bladet intet typet id, bliver
   `blad_noegle` NULL, og indlæsningen fejler i stedet for at gemme stien uden nøgle.
3. En sti, som RDW leverer to gange, står én gang i arkivet (`dedup_source_on_keys`). Vinderen
   afgøres af indholdet; `OmkostningsstedHierarkiId` kommer sidst i rækkefølgen. Er dubletterne
   ikke ens, tæller indlæsningen de fravalgte rækker og logger en advarsel.
4. En sti, der forsvinder fra den fulde indlæsning, markeres som slettet (`dw_is_deleted`,
   `detect_deletes`). Kommer stien tilbage, markeres den som levende igen. Er udtrækket tomt,
   markeres intet som slettet.
5. Arkivet opdaterer kun en række, når indholdet ændrer sig (`update_only_on_change`).
   `RunId`, `RdwTs`, `CreatedOn`, `Modified` og `OmkostningsstedHierarkiId` skifter ved hver
   genindlæsning og tæller ikke som ændring. De skrives, når rækken opdateres af en anden grund.
   Derfor kan det arkiverede `OmkostningsstedHierarkiId` stamme fra en tidligere nat, og det er
   ikke en nøgle (regel 2 i [README.md](README.md)). `cs_okosted` bruger det kun som egenskab på
   koden.
6. De fire SQL-læsere (`pre_stg_Budget_sydax`, `pre_stg_Finanskladdelinje_sydax`,
   `pre_stg_Postering_sydax` og `stg_dim_Kontoplan_sydax`) vælger én række pr.
   `max_OmkostningsstedId`, som de joiner på. De medtager slettede stier, men en levende sti går
   forud for en slettet.
7. `cs_okosted` vælger én række pr. `(Kildesystem, blad_noegle)`, igen med levende stier først.
   En forsvundet sti tæller som slettet og inaktiv, så den taber til en levende række i
   sorteringen fra punkt 4 i
   [okosted_niveau_identitet_beslutningsnotat.md](../okosted_niveau_identitet_beslutningsnotat.md):
   Har koden en levende egen række, vinder den. En knude uden egen række er kun aktiv, hvis en
   levende og aktiv sti går gennem den.

## Accepteret pris

- Nøgleskiftet tømmer arkivet. Migreringen dropper tabellen, hvis den endnu ikke har
  `blad_noegle`, og `staging_infra_source_sydax` opretter den igen med den nye nøgle. Tabellen er
  tom, til næste kørsel af `ext_sydax_omkostningssted_hierarki` og
  `arc_sydax_omkostningssted_hierarki` har genopbygget den fra kilden. Der går ingen historik
  tabt, fordi `StartDateTime` er 1900-01-01 på alle rækker, og indholdet bag hvert id skiftede
  hver nat.
- Det gamle arkiv beholdt en række for hvert id, RDW havde leveret, så eksisterende rækker i
  `fct.Postering` og `fct.Finanskladdelinje` kan bære en forældet sti. Deres delta vælger kun en
  række, når den selv ændrer sig, så en migrering nulstiller alle checkpoints i de to kæder, og
  næste kørsel udleder alle posteringer og finanskladdelinjer igen. Budgettets delta vælger selv
  posterne igen, fordi alle stier får et nyt `dw_timestamp_update`, når arkivet genopbygges.
- Får et omkostningssted en ny version, skifter bladet til den nye versions id. Det giver en ny
  række i arkivet, og den gamle sti markeres som slettet.
