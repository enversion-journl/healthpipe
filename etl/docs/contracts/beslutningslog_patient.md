<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Beslutningslog, del 8 — Patient

Se [hovedloggen](beslutningslog_principper.md) for principper og læsevejledning.

Patient flettes af bidrag fra flere kilder efter samme mønster som Location (del 7): en
ejerskabstabel (`DSA/FHIR/Patient/patient_ownership.py`) angiver for hvert felt, hvilke kilder der
må levere det, og i hvilken rækkefølge. Den første kilde, der har feltet, vinder det. CPR-registret
står først på de felter, det deler med IFDB (EPJ).

## Navne- og adressebeskyttelse

**Et ja fra enten CPR eller EPJ beskytter borgeren.** Beskyttelsen er den eneste undtagelse fra
ejerskabsrækkefølgen. CPR-bidraget sætter altid beskyttelsesflaget, også når svaret er nej. Bygges
patienten efter rækkefølgen alene, ville CPR's nej derfor altid slå EPJ's ja. Byggeren
(`_merged_fields` i `DSA/FHIR/Patient/patient_builder.py`) erstatter i stedet flaget med det
første ja, den finder.

| CPR | EPJ | Beskyttet |
|---|---|---|
| ja | ja eller nej | ja |
| nej | ja | ja |
| nej | nej | nej |
| kender ikke borgeren | ja | ja |
| kender ikke borgeren | nej | nej |

**Alternativ:** CPR's nej vinder for de borgere, CPR kender. Det er ren ejerskabsrækkefølge, og
CPR er den autoritative kilde for beskyttelsen.

**Begrundelse:** Registrets billede af en borger fryser, når CPR holder op med at levere personen,
fx efter en udflytning. Får borgeren beskyttelse bagefter, kan kun EPJ se det, og et forældet nej
fra CPR ville vise navn og adresse på en beskyttet borger. Fejlen skal gå i den sikre retning: en
borger, der maskeres uden grund, er at foretrække frem for en beskyttet borger, der vises.

**Hvad de to kilder siger:** CPR's flag er sat, når en beskyttelse af type 0001 (navne- og
adressebeskyttelse) gælder på byggedagen, dvs. startdatoen er nået, og slettedatoen er ikke nået.
Lokalvejviser- og markedsføringsbeskyttelse (type 2 og 3) sætter ikke flaget. EPJ's flag er
`HAR_ADRESSEBESKYTTELSE` fra `IFDB.PATIENT_OPLYSNINGER_COLUMNA`, et 0/1-flag uden dato eller
beskyttelsestype. Arkivet holder kun den seneste værdi. Hvem der sætter EPJ's flag, og om det
dækker andet end type 0001, er ikke afklaret med EPJ-forvaltningen.

**Betydning for aftager:** For en beskyttet borger er navnet erstattet med "Navnebeskyttet" og
adresserne med én adresse, "Adressebeskyttet". Det gælder i `fhir.Patient`, `fhir.Patient_Address`
og `dim.Borger` og på ressourcen på FHIR-serveren. Ressourcen har heller ingen bopælskommune
(`municipality_code`). Kommunen pr. adresseperiode ligger kun i `ref.BeskyttetPatientKommune` på
staging, som ikke synkes; populationsansvaret bevares derfra (se nedenfor). **`address_protection
= 1` betyder ikke, at CPR har registreret beskyttelsen i dag.** Borgeren kan være beskyttet alene
på EPJ's flag.

**Kendte begrænsninger.** Ophører beskyttelsen i CPR, mens EPJ stadig har flaget sat, forbliver
borgeren maskeret, indtil EPJ's række ændres. Opdaterer EPJ aldrig patientens række, ophører
maskeringen ikke. Desuden genbygges en patient kun, når en af kildernes arkivrækker ændres. Passeres
en beskyttelses start- eller slettedato uden en ny CPR-leverance, følger flaget først med ved den
næste genbygning af personen.

**Status:** Fastlagt.

## Populationsansvar i dim.Borger

**Populationsansvaret følger versionens kommune.** Hver version af borgeren i `dim.Borger` får
populationsansvaret for borgerens bopælskommune i versionens periode (`kommune_id`), via
`ref.KommuneToPopulationsansvar`. En kontakt fra før en flytning hører dermed til det sygehus, der
havde ansvaret dengang.

**En version uden kommune får intet populationsansvar.** Det gælder fx en periode i udlandet eller
en periode med ukendt adresse, og en version med en kommune uden for regionen. Rolle `P`
([populationsansvar i sikkerhedsmodellen](../implementation/sikkerhedsmodel.md#populationsansvar))
giver ikke adgang til den version. For en borger med navne- og adressebeskyttelse gælder det samme for
perioden, selvom versionen ikke viser kommunen (se nedenfor).

**Alternativ:** En version uden kommune får borgerens nuværende populationsansvar.

**Begrundelse:** Regionen havde ikke ansvaret for borgeren i en periode uden en kommune i regionen.
Et populationsansvar på en sådan periode ville give et sygehus adgang til data, det ikke havde
ansvaret for.

**En borger med navne- og adressebeskyttelse får én version pr. skift i populationsansvar**, ikke
én pr. adresseperiode. Versionen har populationsansvaret for perioden, men ingen kommune og ingen
flyttedatoer. Datoen for hvert skift er synlig som versionens gyldighedsperiode, fordi opslaget af
versionen bruger den. I `dim.Borger` kan flytninger inden for samme sygehusområde ikke ses.
`fhir.Patient_Address` har dog stadig start- og slutdatoen for hver tidligere adresseperiode; kun
adressen er ryddet. Tabellen er intern: Den synkes til DSO, men har intet view i `vw_fhir`.
Versioner, der udgår, fx når beskyttelsen starter, får gyldigheden 1900-01-01 til 1900-01-01 og
intet populationsansvar, så hverken deres datoer eller sygehusområdet står tilbage.

**En borger, som kun EPJ kender, får kommunen fra EPJ's adresse.** EPJ's kommunekode står på
adressen på samme måde som CPR's, firecifret, så `kommune_id` og populationsansvaret er udfyldt
også for en borger, som CPR ikke har en adresse på. EPJ har ingen adressehistorik, så borgeren har
én version med den kommune, EPJ har nu. En borger, der blev skrevet, før kommunen kom på EPJ's
adresse, får den ved næste ændring i EPJ. Borgere med en kommune i regionen genbygges i stedet
automatisk ved næste delta-kørsel af Patient fra EPJ.

**Betydning for aftager:** `populationsansvar` kan være forskelligt på versionerne af samme borger
og er NULL på versioner, hvis periode ikke har en kommune i regionen. For en beskyttet borger er
`kommune_id` altid tom, mens `populationsansvar` er udfyldt for perioder i regionen. Antallet af
versioner for en beskyttet borger viser antallet af skift i populationsansvar. Rolle `P` giver
adgang pr. version: Det sygehus, borgeren flytter fra, beholder adgangen til versionerne fra før
flytningen, også når borgeren flytter ud af regionen. Det sygehus, borgeren flytter til, ser kun
versionerne fra flytningen og frem via rolle `P`; de tidligere versioner og en periode i udlandet
ses kun via organisationsadgang.

**Kendte begrænsninger.** En beskyttet borgers kommune pr. periode gemmes i
`ref.BeskyttetPatientKommune` efter skrivningen til FHIR-serveren og ikke i samme transaktion.
Skriver to kørsler samme borger samtidig, kan tabellen ende med perioderne fra den kørsel, der
skrev først til FHIR-serveren. Begge kørsler bygger normalt fra samme CPR-leverance, så perioderne
er de samme; ellers retter det sig ved borgerens næste ændring. Fejler lagringen for en borger uden
rækker i tabellen, genbygger næste delta-kørsel af Patient borgeren.

**Status:** Fastlagt.
