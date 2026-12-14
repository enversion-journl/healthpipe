<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Leverandørkobling i ILS-modellen (beslutningslog)

- **User story:** [internal ticket] — dim.ILSLeverandoer kobles på den eksisterende ILS-model
- **Besluttet:** 2026-11-16 (dækningen målt mod staging samme dag)

## Regel

ILS-tabellerne når leverandøren via `dim.ILSLeverandoer`, som har én række pr.
ILS-leverandørnummer (`lnr`). Leverandørens CVR (`dim.Kreditor`) nås gennem
`dim.ILSLeverandoer.dw_ek_Kreditor`, ikke direkte fra faktaen eller dimensionen. Der
findes dermed kun én kobling fra leverandørnummer til CVR.

Reglen gælder kun tabeller fra ILS. Tabeller fra mySupply og SydAX har intet
ILS-leverandørnummer og beholder `dw_ek_Kreditor`.

En tabel var kandidat, når dens ILS-kildetabel har et `lnr`, eller når den har en
reference til `dim.Kreditor`.

## Resultat

| Tabel | Før | Efter |
|---|---|---|
| fct.Ordre, fct.Ordrelinje, fct.Indkoeb, fct.Varemodtagelse | `dw_ek_ILSLeverandoer` | uændret |
| dim.Aftale | `dw_ek_Kreditor` | `dw_ek_ILSLeverandoer` |
| fct.AftaleVarePris | `dw_ek_Kreditor` | `dw_ek_ILSLeverandoer` |
| fct.Vareudlevering | ingen leverandør | `dw_ek_ILSLeverandoer` |
| dim.LagerbeholdningEgenskaber, dim.AfdelingLagerbeholdningEgenskaber | `lnr` som tekst | `lnr` fjernet |

## Beslutninger pr. kandidat

### dim.Aftale og fct.AftaleVarePris — dw_ek_Kreditor erstattes

Begge har `lnr` i forretningsnøglen, så opslaget er entydigt. Målt 2026-11-16 har
alle 734 aftaler og alle 213.351 prisrækker et `lnr`, der findes i
`dim.ILSLeverandoer`, og alle får samme kreditor via dimensionen som før. Skiftet
ændrede altså ingen CVR-resultater. Før blev CVR kun fundet via `se_nr`; via
dimensionen prøves også `cvr_nr` og `lnr`, når `se_nr` mangler.

`fct.AftaleVarePris` bærer leverandøren direkte og ikke kun via `dw_ek_Aftale`, som
`fct.Ordrelinje` og `fct.Indkoeb` gør.

### fct.Vareudlevering — dw_ek_ILSLeverandoer tilføjes

`dbo.udlev.lnr` står på hver udleveringslinje, så koblingen er én til én. Målt
2026-11-16 på 32,3 mio. linjer:

- 30 % får en leverandør.
- 70 % har intet `lnr` i ILS og får -1.
- 12 linjer har et `lnr` (1013787847), som ILS' leverandørtabel ikke kender. De får
  -1, og faktaen logger en advarsel.

`dim.Vareudlevering.leverandoernummer` bevares som tekst.

### fct.Lagerbeholdning og fct.AfdelingLagerbeholdning — fravalgt

`lnr` står på hver batch i `dbo.lgrbeh` og `dbo.afdlgrbeh`, men ILS udfylder det
næsten aldrig. I det seneste snapshot 2026-11-16 havde 48 af 14.406 lagerlinjer
(0,3 %) en leverandør, og ingen afdelingslagerlinje havde. En FK ville stå på -1
næsten overalt, så den udelades. Begynder ILS at udfylde `lnr`, kan FK'en tilføjes
på faktaen; snapshot-arkiverne gør det muligt at genberegne historikken.

`lnr` er samtidig fjernet fra de to egenskabsdimensioner. Værdien var `MAX(lnr)`
på tværs af alle lagerlinjer med samme egenskaber (placering, udleveringsenhed,
erstatning og prioritet, henholdsvis brik), og en udfyldt værdi blev aldrig
nulstillet. Den beskrev derfor ikke en bestemt lagerlinjes leverandør.

### dim.Lager — fravalgt

`dbo.sgh.lnr` er udfyldt på ét af otte sygehuse. Det er for lidt til en kobling.

### Tabeller fra mySupply og SydAX — uændret

`fct.Faktura`, `fct.Fakturalinje`, `fct.Postering` og `ref.FakturaToPostering`
refererer til `dim.Kreditor`, men har intet ILS-leverandørnummer. De beholder
`dw_ek_Kreditor`.

### dim.Leverandoervare og bridge.LeverandoervareILSVare — uændret

Kildetabellerne har `lnr`, men begge tabeller har grain CVR + leverandørvarenummer
og deles med mySupply. Ét CVR dækker flere `lnr`, så der er ikke én ILS-leverandør
at pege på.

## Eksisterende rækker

Migrationen `20261116_02_ils_leverandoer_kobling.sql` tilføjer kolonnerne med -1
og nulstiller checkpointet for `fct.AftaleVarePris` og `fct.Vareudlevering`, så
næste kørsel udfylder dem. `dim.Aftale` opdateres af sin næste ordinære kørsel.
Første kørsel af `fct.Vareudlevering` efter deploy læser hele `arc.ils_udlev`
(ca. 32 mio. rækker) og tager derfor markant længere tid end normalt.
