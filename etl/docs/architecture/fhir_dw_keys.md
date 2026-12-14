<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# dw-nøgler på de flade fhir-tabeller

De flade `fhir.*`-tabeller bærer `dw_ek_Borger`, `dw_sk_Borger`, `populationsansvar` og
`dw_ek_Organisation`. En aftager kan derfor koble en fhir-række direkte på `dim.Borger` og
`dim.Organisation`, og på den version af borgeren, der gjaldt, da hændelsen skete, uden selv at
slå op via `fhir_Patient_id` og rækkens tidspunkt.

Dokumentet beskriver, hvilke tabeller der har nøglerne, hvordan de slås op, hvornår de
opdateres, og hvordan en ny tabel kobles på. Fortolkningsvalgene, som en aftager skal kende,
står i beslutningsloggen (`etl/docs/contracts/beslutningslog_tvaergaaende.md`, "Flade
tabeller").

## Flowet

Nøglerne sættes af et **dw-nøgleasset**: ét asset pr. fhir-tabel, lavet af én fælles factory
(`create_dw_keys_asset` i `DSA/FHIR/utils/sql_on_fhir/dw_keys_factory.py`). Det kører efter
tabellens SoF-asset og før dens DSO-synk og opdaterer nøglerne direkte i tabellen.

```mermaid
flowchart TB
    AID[("Aidbox<br/>FHIR-server")]

    subgraph DSA["Staging"]
        SOF["sof.view"]
        F0["fhir.Tabel<br/>SoF-kolonner + dw-kolonner<br/><i>dw-kolonnerne er -1 ved INSERT</i>"]
        DIM["dim.Borger<br/><i>fhir_Patient_id + tidspunkt → dw_ek_Borger · dw_sk_Borger · populationsansvar</i><br/>dim.Organisation<br/><i>fhir_Organization_id → dw_ek_Organisation</i>"]
        DK["<b>dw-nøgleasset</b><br/>fhir_dw_keys_tabel<br/><i>ét asset pr. tabel fra én factory</i>"]
        F1["fhir.Tabel<br/><i>samme tabel, nøglerne udfyldt</i>"]

        SOF -->|"sof_view_dfm"| F0
        F0 --> DK
        DIM --> DK
        DK -->|"UPDATE kun hvor en værdi ændres<br/>→ dw_timestamp_update"| F1
    end

    subgraph DSO["DSO"]
        direction LR
        DSOT["fhir.Tabel<br/>med dw-kolonnerne"]
        VW["vw_fhir.Tabel"]
        DSOT --> VW
    end

    AID --> SOF
    F1 -->|"dso_sync_fhir_view_dfm<br/>watermark: dw_timestamp_update"| DSOT

    classDef dwkeys fill:#ffe0b2,stroke:#e65100,stroke-width:3px,color:#000
    class DK dwkeys
```

Kolonnerne ligger på SoF-tabellen med standardværdien -1 (`populationsansvar` NULL), og den
samme DDL køres på staging og DSO. DSO-synken er derfor den samme som for tabeller uden
nøgler: den tager rækkerne med, hvis `dw_timestamp_update` er flyttet.

## Tabellerne

| Tabel | Tidspunkt til `dw_sk_Borger` | Organisation |
|---|---|---|
| `fhir.EpisodeOfCare` | `period_start` (DATETIME2(0)) | `managing_organization_id` |
| `fhir.Appointment` | `start` | arvet fra `fhir.Location` via `performing_location_id` |
| `fhir.CarePlan` | `period_start` (patientens første markør) | `organization_id` |
| `fhir.CarePlan_Activity` | `activity_timestamp` | `organization_id` |
| `fhir.DocumentReference` | `doc_date` | `author_org_ref` |
| `fhir.Encounter` | `period_start` | `service_provider_id` |
| `fhir.Encounter_Location` | `location_period_start`, ellers kontaktens `period_start`; borgeren er kontaktens | arvet fra `fhir.Location` via `location_id`, ellers fra `fhir.Encounter` via `encounter_id` |
| `fhir.Encounter_BedSpace` | `location_period_start`; borgeren er kontaktens | arvet fra `fhir.Bed` via `location_id` |
| `fhir.Bed` | – (kun organisation) | arvet fra `fhir.Location` via `part_of_location_id` |
| `fhir.Location` | – (kun organisation) | `managing_organization_id` |
| `fhir.ServiceRequest` | `authored_on` | `performer_id` → `dw_ek_Organisation_henvist_til`, `requester_id` → `dw_ek_Organisation_henvist_fra` |
| `fhir.WardUnit` | – (kun organisation) | `managing_organization_id` |

En tabel med en patient har `dw_ek_Borger`, `dw_sk_Borger` og `populationsansvar`. En tabel
uden patient, fx Location, har kun organisationsnøglen.

`fhir.CarePlan` er patientens ene "alle markører"-plan. En markør er en række i
`IFDB.EVENTMARKER`, og hver markør er en række i `fhir.CarePlan_Activity`.

Konfigurationen af hver tabel står i `DW_KEYS_CONFIG` i `DSA/FHIR/SqlOnFhir/DWKeys_dfm.py`.

## Opslaget

### Borger og version

`dw_ek_Borger` er borgerens identitet. Den slås op i `dim.Borger` på `fhir_Patient_id` uden
tidspunkt og uden sletteflag, så en borger, der kun findes som slettet, stadig får sin nøgle.

`dw_sk_Borger` er den levende version, der gjaldt på rækkens tidspunkt:

```sql
OUTER APPLY (
    SELECT TOP (1) d.dw_ek_Borger
    FROM dim.Borger AS d
    WHERE d.fhir_Patient_id = f.patient_id
    ORDER BY d.dw_is_deleted, d.dw_valid_from DESC
) AS borger_entity
OUTER APPLY (
    SELECT TOP (1) d.dw_sk_Borger, d.populationsansvar
    FROM dim.Borger AS d
    WHERE d.fhir_Patient_id = f.patient_id
      AND d.dw_is_deleted = 0
      AND row_time.t >= d.dw_valid_from
      AND row_time.t <  d.dw_valid_to
    ORDER BY d.dw_valid_from DESC, d.dw_sk_Borger DESC
) AS borger_version
```

Sorteringen og filteret på `dw_is_deleted` følger `dbo.GetBorgerSK_TVF`, fordi soft-deletede
versioner i `dim.Borger` kan overlappe en levende version. Funktionen selv bruges ikke, fordi
den læser med NOLOCK: en nøgle, der blev læst fra en `dim_Borger`-version, som siden blev
rullet tilbage, ville aldrig blive genberegnet. Versionsopslaget bygges af
`borger_version_apply` i `utils/sql/borger_version.py`, som borgernøglerne på fct- og
dm-tabellerne også bruger ([dwh_borger_keys.md](dwh_borger_keys.md)).

`row_time.t` er rækkens **tidspunkt** som DATETIME2(0). Det er klokkeslættet, som IFDB
leverer det (dansk lokaltid). Et eventuelt offset fjernes uden omregning, og YYYY og YYYY-MM
udfyldes til første dag. På EpisodeOfCare er kolonnen allerede DATETIME2(0) fra
SoF-indlæsningen. På de øvrige tabeller er den den rå FHIR-tekst, og opslaget læser
klokkeslættet med samme regel. En tom tekst tæller som intet tidspunkt, og et tidspunkt, der
ikke kan læses, tælles og logges. Tidspunktet er ikke `dw_timestamp_update`.

**Fremtidige tidspunkter** får borgerens aktuelle version, fordi den gælder til 9999-12-31.

### populationsansvar

`populationsansvar` er `dim.Borger.populationsansvar` på den version, `dw_sk_Borger` peger på,
og læses i samme opslag. Den er NULL, når `dw_sk_Borger` er -1. Sikkerhedsviews kan derfor
filtrere på fhir-rækken uden først at joine til `dim.Borger`.

`dim_Borger` flytter `dw_timestamp_update`, når populationsansvaret ændres, så ændringen fanges
som enhver anden borgerændring. `dim_Borger` sætter populationsansvaret ud fra versionens egen
kommune, så en række fra før en flytning har sygehuset for den kommune, borgeren boede i dengang.

### Organisation

`dw_ek_Organisation` er `dim.Organisation.dw_ek_Organisation`, hvor `fhir_Organization_id`
svarer til rækkens organisationsreference. En tabel med flere organisationsreferencer får én
nøgle pr. rolle, `dw_ek_Organisation_<rolle>`, med samme opslag.

En tabel, hvis organisationskobling er en reference til en anden tabel med dw-nøgler,
**arver** den tabels `dw_ek_Organisation`. Appointment arver fx fra Location via
`performing_location_id`. Opslaget læser nøglen på den refererede række, og rækken
genberegnes, når den refererede rækkes `dw_timestamp_update` flytter sig. Det sker, når SoF
indlæser den refererede række igen, og når dens egen nøgle ændres. En fuld indlæsning af
Location gør derfor alle aftaler til kandidater.

### Flere kilder

Patienten, tidspunktet og en organisationsnøgle kan hver komme fra en anden række eller fra
en ordnet liste af kilder, hvor den første, der giver en værdi, vinder:

* **Patient:** en tabel uden egen patient læser `patient_id` på forælderrækken, fx
  `encounter_id` → `fhir.Encounter.patient_id`. Borgerændringer følges da gennem forælderen.
* **Tidspunkt:** en kilde er en kolonne på rækken selv eller på en refereret tabel med
  dw-nøgler, fx `encounter_id` → `fhir.Encounter.period_start`. Den første kilde med et
  tidspunkt, der kan læses, bruges.
* **Organisation:** en kilde er en reference til `dim.Organisation` eller en arv fra en
  refereret tabel. Den første kilde, der giver en organisation, bruges; en refereret række med
  -1 springes over.

En refereret tabel følges på samme måde som ved arvet organisation: rækken genberegnes, når
den refererede rækkes `dw_timestamp_update` flytter sig. Læses både tidspunkt og organisation
via samme reference, er det én kilde til ændringer.

Reglen er den samme som i field ownership
([fhir_etl_guide.md](../implementation/fhir_etl_guide.md#field-ownership-several-sources-one-resource)),
men i et andet lag. Field ownership vælger mellem kildesystemer for ét felt, før ressourcen
skrives til FHIR-serveren. Dw-nøglerne vælger mellem kolonner og referencer i SQL på
`fhir.*`-tabellerne efter SoF. Et lånt tidspunkt, fx kontaktens start på en diagnose, havner
derfor kun i dw-nøglerne, aldrig i selve FHIR-ressourcen.

### -1 og slettede rækker

**-1 betyder "ingen nøgle":** referencen mangler, den findes ikke i dimensionen, eller (kun
`dw_sk_Borger`) rækken har intet tidspunkt eller ingen levende version på tidspunktet.
`dim.Organisation` har ingen -2-række, så -2 bruges ikke.

**Sletteflaget på fhir-rækken indgår ikke.** Slettemarkerede rækker indlæses, genberegnes og
opdateres som levende rækker. En række, hvis borger kun findes som slettet, får
`dw_ek_Borger`, men `dw_sk_Borger` = -1. Der fryses ingen nøgler.

## Hvornår en række genberegnes og skrives

En række **genberegnes**, når fhir-rækken er ændret, når dens borger er ændret i
`dim.Borger`, eller når dens organisation er ændret i `dim.Organisation` eller en refereret
række, som patienten, tidspunktet eller organisationen læses fra, er ændret. Den **skrives**
kun, hvis mindst én af `dw_ek_Borger`, `dw_sk_Borger`, `populationsansvar` eller en
organisationsnøgle får en ny værdi. Kun skrevne rækker får `dw_timestamp_update` flyttet, og
kun de kommer med i næste DSO-delta.

Eksempel: En borger har 14 forløb. CPR-registret leverer en flytning pr. 1. marts 2026, så
`dim.Borger` får en ny version fra den dato, og `dim_Borger` stempler alle borgerens versioner.

1. Næste kørsel af dw-nøgleassettet finder borgeren blandt de ændrede og genberegner alle 14
   rækker.
2. 3 forløb starter efter 1. marts og får den nye `dw_sk_Borger`. De skrives og får nyt
   `dw_timestamp_update`.
3. De 11 andre giver samme nøgler som før og skrives ikke.
4. DSO-synken overfører de 3 rækker.

En navneændring (type 1) stempler også alle borgerens versioner. Alle 14 rækker genberegnes,
men ingen skrives, fordi nøglerne er uændrede.

Opdateringen kører i batches over primærnøglen, ved en sammensat primærnøgle over dens første
kolonne.

### Checkpoints

Hvert dw-nøgleasset har ét DFM-checkpoint pr. kilde til ændringer, fordi kilderne har hver
sit ur. Checkpointene ligger i `meta.DFMState` under skemaet `fhir`. En tabel uden
borgernøgler, fx Location, har ikke borger-checkpointet.

| Checkpoint | Læser | Sættes til |
|---|---|---|
| `<Tabel>_DWKeys` | `fhir.<Tabel>.dw_timestamp_update` | `MAX(dw_timestamp_update)` i tabellen efter assettets egne skrivninger |
| `<Tabel>_DWKeys_Borger` | `dim.Borger.dw_timestamp_update` | Kørslens start, holdt tilbage til starten af en `dim_Borger`-kørsel, der stadig er i gang (`DfmManager.safe_reader_checkpoint`) |
| `<Tabel>_DWKeys_Organisation` | `dim.Organisation.dw_timestamp_update` og `dw_timestamp_update` på hver refereret tabel, som patienten, tidspunktet eller organisationen læses fra | Kørslens start minus én time |

Mangler et af checkpointene, eller kører assettet i `full_load`, gennemgås hele tabellen.

Kandidaterne findes med `dw_timestamp_update >= checkpoint`, ikke `>`. Tidsstemplerne og
kørslens start er afrundet til hele sekunder, så en skrivning i samme sekund som checkpointet
får samme værdi. Med `>` ville den blive sprunget over. En række, der genberegnes en ekstra
gang, skrives ikke, når nøglerne er uændrede.

**fhir-checkpointet sættes efter egne skrivninger.** Assettet skriver selv i SoF's tabel og
flytter `dw_timestamp_update`. Med et checkpoint fra før kørslen ville næste kørsel se alle de
rækker, den selv lige har opdateret. Det kræver, at SoF ikke skriver i tabellen imens, og det
sikrer låsen (se nedenfor).

**borger-checkpointet holdes tilbage.** `dim_Borger` stempler `dw_timestamp_update`, når dens
MERGE starter, men rækkerne bliver først synlige ved commit. Uden tilbageholdelse kunne
assettet springe en borgerændring over, som var undervejs, mens det kørte.

**organisations-checkpointet ligger en time før kørslens start.** `dim_Organisation` skriver
ingen DFM-kørselslog og committer først til sidst, så en kørsel, der er i gang, kan ikke ses.
Marginen dækker den; rækker, der derved genberegnes igen, skrives ikke, når nøglerne er
uændrede. Den samme margin gælder for de refererede fhir-tabeller.

### Ingen genforsøg af -1

Hver kørsel tæller -1 pr. nøgle blandt de rækker, den genberegner, og logger en advarsel, når
der er nogen. Rækker med -1 genforsøges ikke; de fanges, når en af kilderne ændrer sig:

* **Ukendt patient:** Når borgeren senere oprettes i `dim.Borger`, får rækken et nyt
  `dw_timestamp_update`, og borger-checkpointet finder den. `dim_Borger` stempler alle
  versioner af en borger, den berører, også ved soft-delete og ved type 1-ændringer.
* **Manglende tidspunkt:** Rækken får `dw_sk_Borger` = -1, og det ændrer sig ikke, før SoF
  leverer et tidspunkt. Så er rækken ændret og fanges af fhir-checkpointet.

Derfor er der heller ikke brug for et filtreret indeks på `dw_sk_Borger = -1`.

## Lås og rækkefølge

**Lås:** SoF-assettet og dw-nøgleassettet for samme tabel deler en applikationslås
(`core.mssql_application_lock.application_lock`). Alle SoF-assets fra `create_sof_dfm_asset`
tager låsen for deres tabel, også dem uden dw-nøgler. `sof_organization` bygges ikke af
factoryen og tager ikke låsen, så `fhir.Organization` kræver låsen, før den kan få
dw-nøgler. To kørsler, der vil skrive i samme tabel, venter på hinanden i op til 5 minutter,
hvorefter den sidste fejler.

**Afhængigheder:** dw-nøgleassettet afhænger af sit SoF-asset, af `dim_Borger`, når tabellen
har borgernøgler, af `dim_Organisation`, når en organisation slås op i dimensionen, og af
dw-nøgleassettet for hver refereret tabel. `fhir_dw_keys_encounter_location` afhænger fx af
`sof_encounter_location_dfm`, `dim_Borger`, `fhir_dw_keys_location` og
`fhir_dw_keys_encounter`. DSO-synken af tabellen afhænger af dw-nøgleassettet. Hver tabel har
altså sit eget asset, sin egen kørsel og sine egne checkpoints, så en fejl på én tabel ikke
stopper de andre.

Assettene ligger i gruppen `fhir_dw_keys`, som DFM-jobbene vælger sammen med SoF og DSO-synken.

## Overvågning

Datakvalitetstjekkene ([DQA](dqa/README.md)) har ét subject, dvs. et sæt tjek på én tabel, pr. tabel i `DW_KEYS_CONFIG` (`dqa/config/fhir_dw_keys_subjects.py`), så
en ny tabel med dw-nøgler får tjekkene med det samme. De kører efter DFM-jobbet, som sætter
nøglerne, og dækker også slettemarkerede rækker.

| Tjek | Hvornår | Hvad det fanger |
|---|---|---|
| `sentinel_rate` | Dagligt | Andelen af -1 pr. nøgle. Over halvdelen af rækkerne på `dw_ek_Borger` betyder, at borgeropslaget er holdt op med at virke |
| `dw_sk_borger_reasons` | Dagligt | Hvorfor `dw_sk_Borger` er -1: ukendt borger, intet tidspunkt eller ingen levende version |
| `dw_keys_fresh_lookup` | Ugentligt | Rækker, hvor asset'ets opslag i dag giver andre nøgler eller et andet `populationsansvar` end de gemte: en ændring, som deltaet ikke nåede, eller en kørsel af en dimension fra et andet job siden DFM-jobbet. Tæller pr. kolonne |
| `referential_integrity` | Ugentligt | En nøgle, der ikke findes i dimensionen |

`sentinel_rate` er en observation af andelen af -1, og der er ikke planlagt grænser pr.
kolonne. Den eneste grænse er værnet på `dw_ek_Borger`, som giver en advarsel.
`dw_sk_borger_reasons` er en ren observation. `dw_keys_fresh_lookup` giver en advarsel.

`dw_keys_fresh_lookup` kører opslaget på hver række i tabellen og koster derfor lige så
meget at læse som en fuld genberegning. Er en tabel for stor til at blive tjekket hver uge,
slås tjekket fra ved at tilføje fhir-tabellens navn til `FRESH_LOOKUP_OFF` i
`dqa/config/fhir_dw_keys_subjects.py`. De andre tjek kører stadig på tabellen. En tabel kan
stå på listen, før den får dw-nøgler, så tjekket er slået fra fra starten. Det gælder i dag
`Condition`, `Procedure` og `QuestionnaireResponse` med deres undertabeller.

## Indeks

| Tabel | Indeks | Formål |
|---|---|---|
| `dim.Borger` | `(fhir_Patient_id, dw_valid_from, dw_valid_to) INCLUDE (dw_ek_Borger, dw_sk_Borger, dw_is_deleted, populationsansvar)` | Opslaget; uden det scanner hvert opslag hele `dim.Borger` |
| `dim.Borger` | `(dw_timestamp_update) INCLUDE (fhir_Patient_id)` | Find ændrede borgere |
| `dim.Organisation` | `(fhir_Organization_id) INCLUDE (dw_is_deleted)` | Organisationsopslaget |
| `fhir.<Tabel>` | `(patient_id)` | Find rækkerne for ændrede borgere |
| `fhir.<Tabel>` | `(dw_timestamp_update, dw_timestamp_insert)` | Find ændrede fhir-rækker (watermark-indekset) |

Indekset på `fhir.<Tabel>(patient_id)` får ingen INCLUDE. Kandidatforespørgslen læser kun
`patient_id` og primærnøglen, og genberegningen læser og skriver alligevel selve rækken via
primærnøglen. Nøglekolonner i INCLUDE ville bare skulle opdateres ved hver skrivning.

**Genopbygning efter første fulde gennemgang.** Kolonnerne tilføjes med en standardværdi, og
den første gennemgang skriver nøglerne ind i hver række, så siderne deler sig, og tabellen
vokser markant. Bagefter opdateres nøglerne på stedet. `fhir_dw_keys_index_maintenance` kører
efter DSO-synken i samme job og genopbygger, offline, de indeks på dw-nøgletabellerne på
staging og DSO, der har mindst 1.000 sider og enten er mere end 30 % fragmenteret, under 75 %
tætte, eller allerede har en fill factor og er mere end 5 % fragmenteret. Genopbygningen
sætter fill factor 90, eller 100 for et indeks med dato/tid forrest. Bagefter opdateres
ændrede statistikker.

## Sådan kobler du en ny tabel på

1. **Konfiguration** i `DW_KEYS_CONFIG` i `DSA/FHIR/SqlOnFhir/DWKeys_dfm.py`, med
   `_config(...)`. Tabel og primærnøgle kommer fra SoF-konfigurationen. Angiv:
   * `patient`: `PatientSource("patient_id")`, eller en `PatientSource` med
     `reference_column` og `via`, når patienten står på forælderrækken. Udelad den for en
     tabel uden borger.
   * `times`: en eller flere `TimeSource` i prioriteret rækkefølge; `is_text=True` for en
     tekstkolonne.
   * Organisationen: `organisation_column` (med `organisation_via` ved arv og
     `organisation_sources` for reservekilder efter den), eller `organisation_roles` for en
     nøgle pr. rolle.
2. **Asset:** `fhir_dw_keys_<navn> = create_dw_keys_asset(DW_KEYS_CONFIG["<navn>"],
   sof_asset="sof_<view>_dfm")` i samme fil, og registrér det i
   `DSA/FHIR/SqlOnFhir/__init__.py`. DSO-synkens afhængighed og indeksvedligeholdelsen følger
   af `DW_KEYS_CONFIG`.
3. **Kolonnerne** i en migration og i base-DDL'en (`infrastructure/ddl/tables/fhir/01_tables.sql`):
   `INT NOT NULL` med `DEFAULT -1` for hver nøgle og `populationsansvar NVARCHAR(50) NULL`,
   sidst i tabellen. Migrationen kører på staging og DSO og opfrisker `vw_fhir.<Tabel>`
   med `sp_refreshview`, fordi viewet er `SELECT *`.
4. **SoF-assettet** skal tage tabellens lås. Det gør det, når det er bygget med
   `create_sof_dfm_asset`.
5. **Lineage** i `data_lineage/fhir/fhir_<entitet>.yml` med `Type: FK` på hver nøgle, så
   DQA's referencetjek kommer med, og en række i tabellen ovenfor og i beslutningsloggen, hvis
   tabellen har et fortolkningsvalg.

Første kørsel uden checkpoints gennemgår hele tabellen, så et nyt asset kræver ingen
nulstilling.

## Genberegn en tabel

Skal en tabel genberegnes helt, fx efter en ændret regel, så kør dens dw-nøgleasset med
`mode: full_load`, eller nulstil `<Tabel>_DWKeys` med `meta.usp_dfm_reset` (skema `fhir`), så
næste kørsel gennemgår hele tabellen
([dfm_operations_guide.md §5](../implementation/dfm_operations_guide.md#5-checkpoint-reset)).
Kun rækker, hvor en værdi ændres, skrives og sendes til DSO.
