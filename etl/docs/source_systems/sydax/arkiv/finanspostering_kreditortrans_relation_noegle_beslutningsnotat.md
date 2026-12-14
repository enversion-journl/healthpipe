<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om kreditortransaktionens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

I `Kreditor.Kreditortransaktion` er surrogatnøglen `KreditortransaktionId`, og AX-nøglen er
`ref_VendTransId`.

En postering i `Finans.Finanspostering` (AX-nøgle `ref_LedgertransId`) er koblet til sine
kreditortransaktioner gennem broen `Finans.FinansposteringKreditortransRelation`. Broen kender
kun RDW's surrogatnøgler, `FinansposteringId` og `KreditortransaktionId`.

**`KreditortransaktionId` er ikke stabil mellem nætter.** RDW genindlæser hele
`Kreditor.Kreditortransaktion` hver nat og giver da alle rækker et nyt
`KreditortransaktionId`. Et id peger kun på den rigtige transaktion i det øjebliksbillede af
kilden, det stammer fra. `ref_VendTransId` er stabil og unik og identificerer transaktionen på
tværs af nætter.

Broens udtræk er et delta med tilbageblik (`_LOOKBACK` dage): hver nat hentes broens rækker for
posteringer oprettet inden for tilbageblikket igen. Med `KreditortransaktionId` i broens
arkivnøgle fik en postering derfor en ny bro-række for hver nat i tilbageblikket, og kun den
nyeste række ramte en transaktion i `arc.sydax_kreditortransaktion`, hvor
`KreditortransaktionId` overskrives hver nat. Staging valgte så tilfældigt mellem rækkerne, og
posteringen mistede sin kreditor, når valget faldt på en række uden transaktion.

## Beslutning

**`ref_VendTransId` er kreditortransaktionens nøgle i hele kæden. `KreditortransaktionId`
bruges kun inden for ét øjebliksbillede af kilden.**

1. **Broens udtræk oversætter nøglen i kilden.** `_BRIDGE_SELECT` i
   `etl/DSI/mssql/extract/sydax_extract_configs.py` joiner `Kreditor.Kreditortransaktion` på
   `(Kildesystem, KreditortransaktionId)` i samme forespørgsel som broen og henter
   `ref_VendTransId`. Kun dér stammer de to nøgler fra samme øjebliksbillede. Broen oversatte
   allerede `FinansposteringId` til `ref_LedgertransId` på samme måde. En bro-række, hvis
   transaktion ikke findes eller mangler `ref_VendTransId`, kommer ikke med; det er samme regel
   som for de andre SydAX-tabeller med en AX-nøgle, der kan være NULL.
2. **Broens arkivnøgle er `(Kildesystem, ref_LedgertransId, ref_VendTransId)`** i
   `arc.sydax_finanspostering_kreditortrans_relation`. `KreditortransaktionId` er en almindelig
   kolonne, der overskrives hver nat som i `arc.sydax_kreditortransaktion`. En postering har
   én bro-række pr. kreditortransaktion, uanset hvor mange nætter den udtrækkes igen.
3. **`pre_stg_Postering_sydax` finder transaktionen via `ref_VendTransId`.** Broen joines på
   `(Kildesystem, ref_LedgertransId)` og transaktionsarkivet på
   `(Kildesystem, ref_VendTransId)`, begge arkivernes primærnøgler, så ingen af de to joins
   giver dubletter.
4. **Én række pr. postering vælges deterministisk.** En postering med flere
   kreditortransaktioner har én række pr. transaktion i `stg.pre_Postering_sydax`.
   `stg_fct_Postering_sydax` og `stg_dim_Postering_sydax` beholder samme række efter
   `POSTERING_SYDAX_ROW_ORDER`: først en række, hvis transaktion findes i
   `arc.sydax_kreditortransaktion`, derefter laveste `ref_vend_trans_id`. Begge assets bruger
   samme rækkefølge, så `fct.Postering` og `dim.Postering` beskriver samme transaktion.
   Målt mod hele broen kobler kilden hver postering til højst én kreditortransaktion. Derfor har
   `stg.pre_Postering_sydax` i dag højst én række pr. postering, og valget efter
   `POSTERING_SYDAX_ROW_ORDER` er en sikring, hvis kilden begynder at koble flere transaktioner
   til samme postering.

Det samme gælder `CounterpostsThisKreditortransaktionId` i `arc.sydax_kreditortransaktion`: den
peger på et `KreditortransaktionId` fra udtrækkets nat og kan kun bruges, hvis den oversættes til
`ref_VendTransId` i udtrækket.

## Accepteret pris

- Nøgleskiftet tømmer broens arkiv. En migration nulstiller checkpointene for broen,
  `dim.Postering` og `fct.Postering`, så næste ordinære kørsel genindlæser hele broen fra
  kilden og udleder alle posteringer igen. Rækker fra før skiftet kan ikke få en
  `ref_VendTransId`, fordi deres `KreditortransaktionId` hører til den nat, de blev udtrukket.
  En relation, som kilden har fjernet før genindlæsningen, findes derfor ikke i arkivet.
- En postering med flere kreditortransaktioner bærer kun den valgte transaktions kreditor,
  datoer og beløb i `fct.Postering` og `dim.Postering`. Valget i punkt 4 er en teknisk regel,
  der gør resultatet gentageligt, ikke en forretningsregel. Prisen er i dag teoretisk: målt mod
  hele broen kobler kilden hver postering til højst én kreditortransaktion, så der er kun én
  række at vælge imellem.
