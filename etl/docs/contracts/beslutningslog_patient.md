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

**Et ja fra enten CPR eller EPJ beskytter borgeren.** Beskyttelsen er en af to undtagelser fra
ejerskabsrækkefølgen; den anden er slettemarkøren (se nedenfor). CPR-bidraget sætter altid beskyttelsesflaget, også når svaret er nej. Bygges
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

## Slettemarkør

**CPR-registeret underkender EPJ's slettemarkør, når registeret bruger nummeret.** Slettemarkøren
(`urn:fhir:isDeleted`, `dw_is_deleted`) ejes af EPJ alene og følger `SLETTET` i
`IFDB.PATIENT_OPLYSNINGER_COLUMNA`. Har EPJ slettet sin række, mens registerets statuskode på
personen siger, at nummeret er i brug, sætter byggeren (`build_person` i
`DSA/FHIR/Patient/patient_service.py`) markøren til 0. Nummeret er i brug ved alle CPR's
statuskoder undtagen 30, 50 og 60, også for en borger, der er forsvundet (70), udrejst (80) eller
død (90).

| EPJ `SLETTET` | CPR's status | Slettet |
|---|---|---|
| 0 | alle | nej |
| 1 | i brug (ikke 30, 50 eller 60) | nej |
| 1 | 30, 50 eller 60 | ja |
| 1 | ingen eller ukendt kode | ja |
| 1 | kender ikke borgeren | ja |

**Alternativ:** EPJ vinder altid. Det er ren ejerskabsrækkefølge, og EPJ er den eneste kilde, der
leverer markøren.

**Begrundelse:** EPJ's sletning gælder EPJ's egen række og siger ikke, at borgeren er ophørt med
at findes. En borger, som registeret stadig fører under nummeret, ville ellers forsvinde for de
aftagere, der filtrerer slettede rækker fra.

**Hvorfor 30, 50 og 60 lader markøren stå:** Ved de tre koder er selve nummeret ikke længere
gyldigt: annulleret (30), slettet ved dobbeltnummer (50) eller ændret ved ændring af fødselsdato
eller køn (60). Registeret bekræfter her EPJ's sletning i stedet for at modsige den. Ved 60 lever
borgeren videre under et nyt nummer; at samle det gamle og det nye nummer til én borger hører under
sammenlægningen ved nummerskift og løses ikke af slettemarkøren.

**Betydning for aftager:** `dw_is_deleted = 1` i `fhir.Patient` og `dim.Borger` betyder, at EPJ har
slettet rækken, og at registerets status ikke siger, at nummeret er i brug (se tabellen). Undtaget
er de rækker, der er nævnt under kendte begrænsninger. `dw_is_deleted = 0` betyder ikke, at
borgeren findes som aktiv i EPJ. De øvrige ressourcer (Encounter, EpisodeOfCare, Observation)
følger fortsat kildens slettemarkør uden undtagelse.

**Kendte begrænsninger.** En borger, der blev markeret slettet, før reglen kom til, genbygges af
den næste delta-kørsel af Patient fra EPJ. En slettet række i `fhir.Patient`, hvis ressource er
fjernet fra FHIR-serveren, mens en levende række har samme nummer, genbygges ikke og beholder
markøren.

**Status:** Fastlagt.

## Adressehistorik fra CPR

**Rækker markeret Æ i adressehistorikken (record 023) er ikke adresseperioder**, ligesom A
(annulleret) og K (rettet). Æ er kodningen fra før 2007 af en periode, som en række med nutidens
kommune- og vejkode også bærer: 96 % af Æ-rækkerne har en gyldig række med samme
tilflytningsdato, og Æ-rækkens kommunekode findes ikke i dag. Ca. 4 % har ingen sådan række; de
slutter alle før 2007 og falder ud.

**Alternativ:** Æ tæller som gyldig, og på samme tilflytningsdato vinder den seneste fraflytning.

**Begrundelse:** Med Æ som gyldig kunne Æ-rækken vinde og give versionen en nedlagt kommunekode
uden vej, region eller populationsansvar.

**Betydning for aftager:** En borger med en Æ-periode uden tvilling får et hul før 2007 i
`fhir.Patient_Address`, og i `dim.Borger` strækkes den foregående adresse hen over hullet.

**Vejnavn og postnummer på en tidligere adresse slås op blandt alle personers nuværende
CPR-adresser**, for record 023 har kun koder. Opslaget sker først på adressens UUID, som udpeger
selve adressen, og ellers på kommune- og vejkode; postnummeret på husnummeret og ellers på vejen,
når vejen kun har ét. Vejkoder fra 9900 er CPR's koder for ukendt adresse, udland o.l. og slås ikke
op.

**Alternativ:** Opslag på kommune- og vejkode alene.

**Begrundelse:** Hvor begge kan efterprøves, giver vejkoden en anden vej end adressen selv i 0,08 %
af rækkerne, og kun hvor vejkoden er ændret siden. UUID'en giver samme dækning uden den fejl.

**Betydning for aftager:** Vejnavnet er det, opslaget kendte, da borgeren sidst blev bygget, ikke
navnet på tidspunktet: en omdøbt vej står med sit nuværende navn i historikken. En adresse og en
vej, som ingen har haft som nuværende adresse, siden opslaget blev bygget første gang, står uden
vejnavn og postnummer.

**Status:** Fastlagt.

## Ægtefælle og sogn

**Ægtefællen er en RelatedPerson ved siden af borgerens Patient** (DK Core
`dk-core-related-person`), ikke et felt på Patient. Ressourcen peger på borgeren med `patient`,
har relationen `SPS` og bærer ægtefællens personnummer som identifier. Den flade tabel er
`fhir.RelatedPerson`, og `dim.Borger.aegtefaelle_cpr_nummer` læses derfra. Hvornår nummeret vises,
står nedenfor.

**Alternativ:** En egen extension på Patient med ægtefællens personnummer.

**Begrundelse:** DK Core har en profil til netop relaterede personer, og den kan senere bære
tidligere ægtefæller med periode.

**Kun den nuværende ægtefælle**, dvs. personnummeret fra civilstandsrecorden (012), når
civilstanden er gift (G) eller registreret partnerskab (P). Begge får relationen `SPS`: DK Cores
kodeliste har ingen kode for registreret partnerskab. En tidligere ægtefælle angives ikke; det
kræver CPR's civilstandshistorik (record 029), som ikke er indlæst.

**Én RelatedPerson pr. borger, med et id afledt af borgerens Patient-id.** En ny ægtefælle
overskriver den forrige (type 1). Har borgeren ikke længere en ægtefælle, markeres ressourcen
slettet (`dw_is_deleted = 1`), og ægtefællens personnummer fjernes fra den i samme skrivning.
Rækken i `fhir.RelatedPerson` står tilbage med borgerens `patient_id` og tom `related_ssn`.

**Alternativ:** Id afledt af borgerens personnummer.

**Begrundelse:** Personnummeret kan skifte. Borgeren ville da få en ny ressource, og den gamle
ville stå tilbage. Patient-id'et er det samme hele livet.

**Afvigelser fra DK Core-profilen.** Identifier-systemet er `urn:dk:cpr` som på Patient og de
øvrige ressourcer, ikke profilens `urn:oid:1.2.208.176.1.2`. Ressourcen har intet navn (valgfrit i
profilen); navnet findes via ægtefællens egen Patient. DK Cores anbefalede mærke
`meta.security = R` ved navne- og adressebeskyttelse bruges ikke; ægtefællens personnummer fjernes
i stedet fra ressourcen.

**Sognet er kun den nuværende adresses** (record 038). CPR leverer ikke sogn for tidligere
adresser.

**En borger med navne- og adressebeskyttelse får hverken ægtefælle eller sogn.** Sognet ville
afsløre bopælsområdet, og ægtefællens egen række bærer typisk den fælles adresse. Borgeren får
ingen RelatedPerson; en eksisterende markeres slettet og mister ægtefællens personnummer. På
tidligere versioner i `dim.Borger` og tidligere rækker i `fhir.Patient_Address` ryddes ægtefælle og
sogn også.

**Ægtefællens personnummer vises kun, når ægtefællen selv er en kendt Patient uden navne- og
adressebeskyttelse.** Det gælder `vw_fhir.RelatedPerson.related_ssn` og
`dim.Borger.aegtefaelle_cpr_nummer`; ellers er feltet tomt. Betingelsen er, at `fhir.Patient` har
en række med ægtefællens personnummer, som ikke er slettet og ikke er beskyttet. Viewet afgør det
ved læsning, så en ægtefælle, der bliver beskyttet, maskeres, så snart ægtefællens Patient er
opdateret. `dim.Borger` er materialiseret: en borger bygges om, når ægtefællens Patient ændres, og
nummeret fjernes da på alle borgerens versioner.

**Alternativ:** Vis nummeret, medmindre ægtefællen vides at være beskyttet.

**Begrundelse:** Er ægtefællen beskyttet og borgeren ikke, ville ægtefællens personnummer stå ved
siden af den adresse, de typisk deler. Byggeren kan ikke fjerne det, fordi borgeren ikke bygges om,
når ægtefællen bliver beskyttet. For en ægtefælle uden egen Patient kendes beskyttelsen ikke, og
fejlen skal gå i den sikre retning. Reglen kan lempes, hvis politikken senere tillader at vise
nummeret, fx ved at slå ægtefællens beskyttelse op i CPR-registret.

**Betydning for aftager:** Et tomt `aegtefaelle_cpr_nummer` eller `related_ssn` betyder ikke, at
borgeren er ugift; civilstanden står i `civil_status_kode`. Rækken i `vw_fhir.RelatedPerson` findes
stadig med `dw_is_deleted = 0`, når nummeret er maskeret.

**Kendte begrænsninger.** Maskeringen ligger i viewet og i `dim.Borger`. Ressourcen på FHIR-serveren
og tabellen `fhir.RelatedPerson` bag viewet bærer ægtefællens personnummer, også når ægtefællen er
beskyttet. I `dim.Borger` følger maskeringen først med ved den kørsel, der følger ægtefællens
ændring. En borger, der kun oprettes som reference fra en anden kilde, får sin RelatedPerson, men en
ægtefælle fjernes først ved borgerens næste opdatering fra CPR eller EPJ.

**Status:** Fastlagt.
