<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Borgernøgler på fct- og dm-tabellerne

En fct- eller dm-tabel med `dw_ek_Borger` kan også bære `dw_sk_Borger` og
`populationsansvar`. Så kan en aftager, fx et datamart-view, koble rækken direkte på den
version af borgeren i `dim.Borger`, der gjaldt, da hændelsen skete, uden selv at slå op på
`dw_ek_Borger` og rækkens tidspunkt.

Mønsteret er det samme som dw-nøglerne på de flade fhir-tabeller
([fhir_dw_keys.md](fhir_dw_keys.md)), men slankere. Borgerens identitet står allerede på
rækken som `dw_ek_Borger`, så kun versionen slås op. Fortolkningsvalgene, som en aftager skal
kende, står i beslutningsloggen (`etl/docs/contracts/beslutningslog_tvaergaaende.md`,
"Borgernøgler på fct- og dm-tabellerne").

## Flowet

Kolonnerne sættes af et **borgernøgleasset**: ét asset pr. tabel, lavet af én fælles
factory (`create_borger_keys_asset` i `DSA/SQL/borger_keys/factory.py`). Det kører efter det
asset, der skriver tabellen, og før tabellens DSO-synk, og opdaterer kolonnerne direkte i
tabellen.

```mermaid
flowchart LR
    DFM["ifdb_dfm_daily_job<br/><i>… dim_Borger …</i>"]
    subgraph BK["dwh_borger_keys_job"]
        K2["borger_keys_&lt;schema&gt;_&lt;tabel&gt;<br/><i>alle registrerede tabeller</i>"]
        S2["dso_sync_&lt;tabel&gt;"]
        K2 --> S2
    end
    subgraph PUB["Kildens publish-job"]
        W["fct_/dm_-asset<br/>skriver tabellen"]
        K1["borger_keys_&lt;schema&gt;_&lt;tabel&gt;"]
        S1["dso_sync_&lt;tabel&gt;"]
        W --> K1 --> S1
    end
    DFM -->|"dwh_borger_keys_sensor<br/>SUCCESS"| BK
    BK -->|"kildens publish-sensor<br/>SUCCESS, FAILURE eller CANCELED"| PUB
```

Samme asset vælges af to job:

* **Kildens publish-job** sætter nøglen på ændrede rækker, før de synkes. Nye rækker får
  kolonnerne allerede i skriverens INSERT, efter samme regel, så assettet ikke skriver dem en
  gang til. Ellers ville hver ny række få `dw_timestamp_update` efter `dw_timestamp_insert` og
  se ud som en ændret række.
* **`dwh_borger_keys_job`** følger borgerændringer. `dwh_borger_keys_sensor` starter det efter
  hver vellykket `ifdb_dfm_daily_job`, også de nætter, hvor kilden ikke publicerer. Jobbet
  synker tabellernes ændrede rækker til DSO, dvs. alle rækker efter synkens watermark, ikke kun
  dem, assettet selv har skrevet.

Er skriverens seneste kørsel af tabellen (i `meta.DFMRunLog`) ikke en succes, springer
borgernøgleassettet tabellen over uden at materialisere, og Dagster springer så tabellens
DSO-synk over. En skriver, der har committet sine rækker og derefter fejlet, fx på en
kontroltotal, når derfor ikke DSO via `dwh_borger_keys_job`. Assettet fejler ikke, for det er
skriveren, der har fejlet, og den fejl står allerede på skriverens egen kørsel.

Kildens publish-sensor lytter på `dwh_borger_keys_job` i stedet for `ifdb_dfm_daily_job`, uanset
om jobbet lykkes, fejler eller bliver annulleret: der er én sensor pr. status (SUCCESS, FAILURE og
CANCELED). En fejl i borgernøglerne, fx en låse-timeout eller en fejl i en anden tabel, holder
derfor ikke en ny leverance tilbage: skriveren sætter selv nøglerne på nye rækker, og
publish-jobbet kører kildens borgernøgleasset igen før factens DSO-synk. Kæden er lineær for de
kørsler, sensorerne starter, så de to job skriver ikke i samme tabel samtidig. Start derfor ikke
kildens publish-job manuelt, mens `dwh_borger_keys_job` kører: borgernøgleassettet kan have set
en vellykket skriver, før publish fejler, og jobbets DSO-synk sender så den fejlede skrivers
rækker videre.

`dwh_borger_keys_job` synker kun tabellerne selv, ikke de dimensioner, de peger på. Er en
publish fejlet, efter fact-tabellen er skrevet, men før dimensionerne er synket, kan
fact-rækkerne nå DSO før deres dimensionsrækker. Dimensionerne følger med næste publish. Det
starter normalt lige efter, men DRG's publish springer over, mens en DRG-indlæsningskø kører, og
venter så til næste nat. DSO har ingen fremmednøgler, så synken fejler ikke.

## Tabellerne

| Tabel | Tidspunkt til `dw_sk_Borger` |
|---|---|
| `fct.DRGKontakt` | `dw_haendelsestidspunkt` (kontaktens indlæggelsestidspunkt) |
| `fct.Udredningsforloeb` | `dw_haendelsestidspunkt` (forløbets startmarkør) |
| `fct.UdredningsretMarkoer` | `dw_haendelsestidspunkt` (markørdatoen) |

Konfigurationen står i `BORGER_KEYS_CONFIG` i `DSA/SQL/borger_keys/config.py`.

## Opslaget

`dw_sk_Borger` er den levende version, der gjaldt på rækkens tidspunkt:

```sql
OUTER APPLY (
    SELECT TOP (1) d.dw_sk_Borger, d.populationsansvar
    FROM dim.Borger AS d
    WHERE d.dw_ek_Borger = f.dw_ek_Borger
      AND d.dw_is_deleted = 0
      AND row_time.t >= d.dw_valid_from
      AND row_time.t <  d.dw_valid_to
    ORDER BY d.dw_valid_from DESC, d.dw_sk_Borger DESC
) AS borger_version
```

Blokken bygges ét sted, `borger_version_apply` i `utils/sql/borger_version.py`, og bruges
også af dw-nøglerne på fhir-tabellerne, som slår op på `fhir_Patient_id` i stedet. Reglen er
den samme som i `dbo.GetBorgerSK_TVF`, men uden NOLOCK.

* **Tidspunktet** er `dw_haendelsestidspunkt`, DWH-standardens kolonne til Type 2-opslag. En
  tabel kan i stedet angive en anden `DATETIME2`-kolonne eller en liste af kolonner, hvor den
  første med en værdi bruges.
* **En negativ `dw_ek_Borger`** føres uændret over: -1 (ukendt), -2 (ikke relevant) og -99
  (maskeret) giver samme værdi i `dw_sk_Borger`.
* **-1** står desuden på en række med en borger, når rækken mangler et tidspunkt, eller
  borgeren ikke har en levende version på tidspunktet.
* **`populationsansvar`** er værdien på den version, `dw_sk_Borger` peger på, og NULL uden
  version.

Rækkens eget `dw_is_deleted` indgår ikke. Slettemarkerede rækker får kolonnerne efter samme
regel som levende rækker.

## Hvornår en række genberegnes og skrives

En række **genberegnes**, når den selv er ændret, eller når dens borger er ændret i
`dim.Borger`. Den **skrives** kun, hvis `dw_sk_Borger` eller `populationsansvar` får en ny
værdi. Kun skrevne rækker får `dw_timestamp_update` flyttet, så DSO-synken stadig er et delta.

Opdateringen kører i batches over tabellens primærnøgle. Primærnøglen står ikke i
konfigurationen; assettet læser den fra `sys.indexes`, når det kører, og fejler, hvis tabellen
ikke har en primærnøgle med én kolonne.

### Checkpoints

Checkpointene ligger i `meta.DFMState` under tabellens eget skema (`fct` eller `dm`).

| Checkpoint | Læser | Sættes til |
|---|---|---|
| `<Tabel>_BorgerKeys` | `<schema>.<Tabel>.dw_timestamp_update` | `MAX(dw_timestamp_update)` i tabellen efter assettets egne skrivninger |
| `<Tabel>_BorgerKeys_Borger` | `dim.Borger.dw_timestamp_update` | Kørslens start, holdt tilbage til starten af en `dim_Borger`-kørsel, der stadig er i gang (`DfmManager.safe_reader_checkpoint`) |

Mangler et checkpoint, eller kører assettet i `full_load`, gennemgås hele tabellen. Et nyt
asset kræver derfor ingen nulstilling. Kandidaterne findes med `>=`, af samme grund som på
fhir-tabellerne.

## Lås

Assettet, der skriver tabellen, og borgernøgleassettet tager samme applikationslås
(`core.mssql_application_lock.application_lock`, navnet fra
`BorgerKeysConfig.lock_name`). Tabel-checkpointet sættes efter assettets egne skrivninger, så
en skrivning fra kildens asset midt i en kørsel ville blive sprunget over uden låsen. To
kørsler, der vil skrive i samme tabel, venter på hinanden i op til 5 minutter, hvorefter den
sidste fejler.

## Overvågning

`dqa/config/dwh_borger_keys_subjects.py` har ét subject pr. tabel i `BORGER_KEYS_CONFIG`. De
har deres eget DQA-job, `dqa_dwh_borger_keys_daily_job` og `dqa_dwh_borger_keys_weekly_job`,
som `dqa_borger_keys_after_job` starter efter `dwh_borger_keys_job`.

| Tjek | Hvornår | Hvad det fanger |
|---|---|---|
| `sentinel_rate` | Dagligt | Andelen af -1 i `dw_sk_Borger` |
| `dw_sk_borger_reasons` | Dagligt | Hvorfor `dw_sk_Borger` er -1: ukendt borger, intet tidspunkt eller ingen levende version |
| `dw_keys_fresh_lookup` | Ugentligt | Rækker, hvor opslaget i dag giver en anden `dw_sk_Borger` eller et andet `populationsansvar` end de gemte |
| `referential_integrity` | Med tabellens øvrige referencetjek | En `dw_sk_Borger`, der ikke findes i `dim.Borger`; kommer fra tabellens lineage og ligger på tabellens eget DWH-subject |

De to første er observationer. `dw_keys_fresh_lookup` giver en advarsel.

`referential_integrity` kører ikke i borgernøglernes DQA-job, men i `dqa_dwh_weekly_job` sammen
med tabellens øvrige referencetjek. Det job startes af `dqa_erp_daily_after_dfm`,
`dqa_drg_after_publish` og `dqa_udredningsret_after_publish`, og kun når den kørsel, der udløser
sensoren, sker en lørdag. De tre sensorer er stoppet som standard, så tjekket kører først, når
en af dem er startet.
`dw_keys_fresh_lookup` fanger også en `dw_sk_Borger`, der ikke findes i `dim.Borger`, fordi
opslaget i dag giver en anden nøgle end den gemte.

`dqa_borger_keys_after_job` og kildens publish-sensor starter på samme kørsel af
`dwh_borger_keys_job`. Læser `dw_keys_fresh_lookup` en tabel, mens publish-jobbet har ændret
`dw_ek_Borger` eller tidspunktet på en række, men før dets borgernøgleasset har kørt, tælles
rækken med. Den er rettet, når publish-jobbet er færdigt.

Et view, der joiner på `dw_sk_Borger`, finder sentinelrækken -1 i `dim.Borger` for en
række med -1.

## Indeks

| Tabel | Indeks | Formål |
|---|---|---|
| `dim.Borger` | `IX_Dim_Borger_Temporal (dw_ek_Borger, dw_valid_from, dw_valid_to) INCLUDE (dw_sk_Borger, dw_is_deleted, populationsansvar)` | Opslaget |
| `dim.Borger` | `IX_Dim_Borger_TimestampUpdate (dw_timestamp_update) INCLUDE (fhir_Patient_id, dw_ek_Borger)` | Find ændrede borgere |
| `<schema>.<Tabel>` | `(dw_ek_Borger)` | Find rækkerne for ændrede borgere |
| `<schema>.<Tabel>` | `(dw_timestamp_update)` | Find ændrede rækker (watermark-indekset) |

## Sådan kobler du en ny tabel på

1. **Konfiguration** i `BORGER_KEYS_CONFIG`: `BorgerKeysConfig(schema=..., table=...,
   writer_asset=...)`. Angiv `times` kun, når tabellen ikke bruger `dw_haendelsestidspunkt`.
2. **Kolonnerne** i en migration og i base-DDL'en, sidst i tabellen:
   `dw_sk_Borger INT NOT NULL CONSTRAINT DF_<Tabel>_dw_sk_Borger DEFAULT -1` og
   `populationsansvar NVARCHAR(50) NULL`. Migrationen kører på staging og DSO og opfrisker
   views over tabellen med `sp_refreshview`, hvis de er `SELECT *`.
3. **Indeks** på `(dw_ek_Borger)` og `(dw_timestamp_update)`, hvis tabellen ikke har dem.
4. **Skriveren** tager tabellens lås og sætter kolonnerne i sin INSERT med
   `new_row_keys_sql` fra `DSA/SQL/borger_keys/engine.py`. Dens UPDATE må ikke have dem i
   `SET` eller i ændringstjekket: så ville den skrive dem uden for assettets checkpoints.
5. **DSO-synken** afhænger af borgernøgleassettet: `*borger_keys_deps(<skriverens asset>)` i
   synk-assettets `deps`. Så vælger `dwh_borger_keys_job` synken af sig selv.
6. **Kildens publish-job** vælger borgernøgleassettet, og kildens publish-sensor lytter på
   `dwh_borger_keys_job`.
7. **Lineage**: `dw_sk_Borger` med `Type: FK`, så DQA's referencetjek kommer med, og
   `FK-Target: dim.Borger`, så stjerneskemaet kobler kolonnen til `dim.Borger`. Desuden
   `populationsansvar`.

## Genberegn en tabel

Kør tabellens borgernøgleasset med `mode: full_load`, eller nulstil `<Tabel>_BorgerKeys`
med `meta.usp_dfm_reset` (tabellens skema), så næste kørsel gennemgår hele tabellen. Kun
rækker, hvor en værdi ændres, skrives og sendes til DSO.
