<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Beslutningslog — ILS-brugere (dim.ILSBruger)

Se [hovedloggen](beslutningslog_principper.md) for principper og
læsevejledning. Dækningen her er det tværgående brugeropslag i ERP-sporet ILS →
dimensionel model: hvordan brugerkolonnerne på ILS-transaktionerne kobles til
`dim.ILSBruger` (én række pr. initialer fra `dbo.zz_oper`). Det gælder
`fct.Indkoeb`, `fct.Varemodtagelse`, `fct.Ordre`, `fct.Ordrelinje`,
`fct.Vareudlevering`, `dim.ILSVare`, `dim.ILSLeverandoer` og `dim.Aftale`. Valg, der
kun gælder én fakta, står i dens egen log, fx [Indkøb](beslutningslog_indkoeb.md) og
[Varemodtagelse](beslutningslog_varemodtagelse.md). Tallene nedenfor er målt på
staging-arkivet 13. og 16. november 2026; `zz_oper` har 14.227 initialer.

## Udledte brugere

**En brugerværdi på højst 6 tegn uden komma, der hverken er initialer eller bruger-id
i `zz_oper`, bliver en udledt bruger.** I stedet for `-1` opretter pipelinen en række
i `dim.ILSBruger` med værdien som initialer, `active = 0` og `er_udledt = 1`. En
længere værdi eller en liste giver `-1` (afsnittet *Hvornår `-1`*). Navn, bruger-id og
sygehus er NULL. `source_table` viser den transaktionstabel, værdien blev set i
(`ils_ordvlev` osv.; ved flere den alfabetisk første i den kørsel, der opretter
rækken), mens `zz_oper`-brugere har `source_table = 'ils_zz_oper'`. `er_udledt = 1` er
netop de rækker, hvor `source_table` ikke er `'ils_zz_oper'`. Værdien tages som
initialer uden yderligere filter, også systemværdier som `EDI` og login-id'er, og også
når den kommer fra en bruger-id-kolonne som `ordh.bd_oprid`. Værdier af lutter cifre
er almindelige initialer: `zz_oper` har selv numeriske initialer, og over 90 % af
ciffer-rækkerne i `indkob.bruger` matcher dem. *Aftager:* filtrér på `er_udledt = 0`
for kun at se de brugere, ILS kender. En udledt bruger er en værdi, der står på en
transaktion, ikke en bekræftet person. *Status:* Fastlagt.

**En værdi, der matcher en eksisterende bruger, bliver aldrig udledt.** Kandidaterne
og faktaerne bruger de samme opslagshjælpere, så de to er enige om, hvad et match
er. En udledt række overskriver heller aldrig en rigtig bruger: `dim_ILSBruger`
MERGE'r kun `zz_oper`-rækkerne og indsætter bagefter de udledte, hvis nøglen ikke
findes, så en kandidat med samme initialer som en pensioneret bruger opdaterer
ikke denne. *Aftager:* en værdi, der kun står som initialer på en pensioneret
bruger, peger på den pensionerede brugers række (`active = 0`), ikke på en ny udledt
række. *Status:* Fastlagt.

**Dukker initialerne bag en udledt bruger senere op i `zz_oper`, overtager den
rigtige bruger rækken.** Samme clean code giver samme nøgle, så `er_udledt` bliver
0, `source_table` bliver `'ils_zz_oper'`, og alle attributter udfyldes. Faktarækker,
der allerede peger på nøglen, behøver ingen ændring. *Aftager:* intet; nøglen får
blot navn og sygehus ved overtagelsen. *Status:* Fastlagt.

**Kandidaterne læses med `dim.ILSBruger`'s delta, med to dages margen.**
`stg_dim_ILSBruger` bygger `zz_oper`-delen fuldt hver kørsel. Kandidaterne læses
fra arkivrækker med `dw_timestamp_update` senere end `dim.ILSBruger`'s checkpoint
minus 2 dage; `full_load` og en første kørsel uden checkpoint læser alt. Margenen
dækker rækker, der arkiveres mellem stagingens læsning og dim'ens checkpoint; uden
den ville en sådan række aldrig blive læst, og faktaen ville fejle ved hver kørsel.
Den er adskilt fra ext→arc-lookback'et, som er nødvendigt, fordi ILS stempler
`sysdato` med hele datoer; kandidatlæsningen filtrerer på vores eget
`dw_timestamp_update`, hvor ILS' datoopløsning ikke spiller ind. Kandidater er
idempotente, så margenen koster kun læsning. De store arkivtabeller (udlev, ordvare,
indkob, ordvlev, ordh) læses derfor ikke fuldt i hver kørsel; `ils_lev`, `ils_lafth` og
`ils_vare` er undtaget fra delta-filteret (næste post). *Aftager:* intet. *Status:*
Fastlagt.

**`ils_lev`, `ils_lafth` og `ils_vare` læses altid fuldt, også i en delta-kørsel.**
Deres dimensioner stager rækker, der ikke er ændret: `dim_ILSLeverandoer` og
`dim_Aftale` stager hver række i hver kørsel, og `dim_ILSVare` stager uændrede
varer, når hub'ens lager-, bridge- eller opslagsakse rører dem. Har sådan en række en
værdi, som engang kun matchede en bruger på bruger-id, og forsvinder det match
senere, ville dim'en stage en reserve-clean code: `ILSBRUGER_` + værdien, som
opslaget danner, når ingen bruger matcher. Ingen kørsel har oprettet den, fordi
rækken aldrig kommer ind i delta-vinduet. `check_ilsbruger_mapped` ville så
fejle ved hver planlagt kørsel. `lev` (ca. 39.000 rækker) og `lafth` (ca. 649) er
små, og `arc.ils_vare` (ca. 264.000 rækker) har intet indeks på
`dw_timestamp_update`, så dens delta-gren ville alligevel læse hele tabellen. Den
fulde læsning koster derfor næsten intet. Alle andre kilder beholder delta-filteret.
Delta for de tre tabeller og et indeks på `arc.ils_vare` blev overvejet og fravalgt
(2026-11-17): tilfældet er sjældent (målt 2026-11-13: ingen værdier i `lev` eller
`lafth`, der kun matcher et bruger-id, og én værdi på 66 rækker i
`vare.oprbruger`), men med delta ville det give en natlig fejl, der kræver en manuel
`full_load` af ILSBruger-kæden. *Aftager:* intet. *Status:* Fastlagt.

**Den første kørsel efter udrulningen læser alle kandidater.** Migrationen
`20261116_01_dim_ilsbruger_checkpoint_reset.sql` nulstiller `dim.ILSBruger`'s
checkpoint til NULL, så `stg_dim_ILSBruger` læser alle kildetabeller fuldt, som ved
en `full_load`. Uden den ville en planlagt delta-kørsel kun læse kandidater fra de
seneste dage, mens samme kørsel kan genindlæse gamle arkivrækker via en anden tabels
ændring: en varemodtagelse via ordrehovedet eller -linjen, en ordrelinje via `ordh`
eller `lev`, en ordre, hvis vinder vælges blandt alle arkivrækker, og en vare via
ILSVare-hub'en. Rækkerne ville bære reserve-clean codes, som ingen kørsel har
oprettet, og `check_ilsbruger_mapped` ville fejle. I det planlagte job
(`erp_daily_dfm_job`) kører kæden før faktaerne og dimensionerne, fordi de afhænger
af `map_ILSBruger`, og `dim_ILSBruger` sætter checkpointet igen, så kun den første
kørsel læser alt. På DSO og på en database, hvor kæden ikke har kørt, gør migrationen
intet; dér læser den første kørsel alt i forvejen. Eksisterende fakta- og
dimensionsrækker får stadig først deres nye nøgler ved en manuel `full_load`, hvor
ILSBruger-kæden er valgt med (afsnittet *Nøgler ved ændringer i `zz_oper`*).
*Aftager:* intet. *Status:* Fastlagt.

## Opslagsrækkefølge

**Initialroller slår op på initialer og ellers bruger-id; kaskaderoller omvendt.**
Initialroller er `indkob.bruger`, `ordvlev.bruger`, `ordh.bruger`, `ordvare.oprini`,
`ordvare.bruger`, `udlev.bruger`, `vare.oprbruger`, `lev.oprbruger`, `lev.bruger` og
`lafth.bruger`. Kaskaderoller er `ordh.bd_oprid` og `indkob.godkbruger`; de
indeholder bruger-id (ældre rækker initialer) og slås op på bruger-id og ellers
initialer. Matcher værdien intet, danner opslaget reserve-clean coden (`ILSBRUGER_` +
værdien), og en udledt bruger dækker den. Alle roller normaliserer værdien først
(trim, store bogstaver og CPR-sløring), så en CPR-lignende værdi aldrig kan matche
som initialer.
*Aftager:* ingen forskel i brug; rollerne hedder `oprettet_af`, `ajourfoert_af` og
`godkendt_af`. *Status:* Fastlagt.

**Initialroller har en bruger-id-fallback, fordi ILS skrev login-id i stedet for
initialer indtil 2020-06-16.** 102.754 rækker i `ordvlev.bruger`, `ordvare.bruger`,
`ordh.bruger`, `ordvare.oprini` og `vare.oprbruger` matcher kun en brugers bruger-id.
Der er 72 distinkte værdier i `ordvlev.bruger`, 20 i `ordvare.bruger`, 9 i
`ordh.bruger` og 1 i hver af de to andre. Næsten alle er login-id'er (tre bogstaver,
et ciffer og to bogstaver, eller tre bogstaver og to cifre), og hver matcher præcis
én brugers bruger-id. Ingen række, der er ændret efter 2020-06-16, bærer dem. Den
samme person står i samme kolonne med sine egne initialer i samme periode. For
`ordvlev.bruger` falder andelen uden match fra 2,1 % til 1,3 % med fallbacken, og de
1,3 % peger nu på udledte brugere. *Aftager:* samme person får samme nøgle, uanset
om kilden har initialer eller login-id. *Status:* Fastlagt.

## Hvornår `-1`

**`-1` betyder kun: værdien er tom, over 6 tegn eller en liste.** Over 6 tegn er
ikke initialer, og `dim.ILSBruger.initialer` er `NVARCHAR(6)`. Grænsen er også
CPR-værnet: CPR-numrene i `ordh.bd_oprid` (2 distinkte værdier, 18.038 ordrer fra
2008–2013) er 10 eller 11 tegn og bliver hverken en række i `dim.ILSBruger` eller
en kandidat i staging. Længdefilteret ligger før noget skrives. En værdi med komma
er en liste og giver `-1`, også når den er højst 6 tegn. Antallet af afviste værdier
pr. kilde logges. *Aftager:* `-1` er aldrig et manglende match; ellers peger nøglen
på en rigtig eller udledt bruger. *Status:* Fastlagt.

**Lister i `godkbruger` deles ikke op.** Alle 1.318 værdier over 6 tegn i
`indkob.godkbruger` (der ikke har CPR-form) er kommaseparerede lister af initialer,
7–20 tegn; ved 20 tegn er listen formentlig afskåret. De skrives stadig (seneste
2026-11-10). At dele dem i flere godkendere kræver en bridge og er ikke med, og den
afskårne liste ville være ufuldstændig. Godkenderen er derfor `-1` på de rækker.
*Aftager:* mindst 7.211 indkøbslinjer har en liste som godkender, og godkenderen kan
ikke ses for dem. *Status:* Fastlagt.

**De 38 gamle id'er i `ordh.bd_oprid` giver `-1`.** 38 enkelte id'er på 7–10 tegn,
mest bogstaver, nogle med mellemrum eller et ciffer, står på 24.617 ordrer fra
2000–2016; formentlig gamle brugernavne. De er over 6 tegn og følger reglen ovenfor,
selv om de ikke er CPR-numre. Sammen med de to CPR-værdier er det 1,2 % af ordrerne.
*Aftager:* `-1` på `fct.Ordre.dw_ek_ILSBruger_oprettet_af` for en ordre fra
2000–2016 kan være et gammelt brugernavn eller et CPR-nummer. *Status:* Fastlagt.

## Rå værdier, der er fjernet

**Faktaerne og dimensionerne gemmer ikke længere den rå brugerværdi.** Brugerens
oplysninger findes kun via referencen til `dim.ILSBruger`. Fjernet er
`dim.Ordre.ordre_oprettet_af`, `dw_ek_ILSBruger_oprettet_af`, `ajourfoert_bruger`,
`dw_ek_Dato_ajourfoert` og `dato_tid_ajourfoert` (nøglerne og datoen er flyttet til
`fct.Ordre`), `dim.Vareudlevering.bruger`, `dim.ILSVare.opr_bruger` og
`opr_bruger_navn`, `dim.ILSLeverandoer.opr_bruger` og `ajourfoert_bruger` samt
`dim.Aftale.bruger`. Undtaget er `dim.Vareudlevering.afleveringsoperatoer`, som
bliver, som den er: kildekolonnen `udlev.aflevoper` er tom i hele arkivet, så der er
intet at koble. Det er et breaking change for datamarterne; det udrulles i samme
release som de nye nøgler, og datamart-teamet varsles før release. *Aftager:* læs
brugeren via `dw_ek_ILSBruger_*` og `dim.ILSBruger`. *Status:* Fastlagt.

**`ordre_oprettet_af` fjernes; kun værdierne over 6 tegn går tabt.** Et opretter-id
uden match peger på en udledt bruger. De eneste værdier uden spor er de 2
CPR-værdier og de 38 gamle id'er (afsnittet ovenfor), og CPR-værdierne ville
alligevel være sløret. Det følger `fct.Indkoeb`'s beslutning om ikke at gemme rå
brugerværdier. *Status:* Fastlagt.

**`dim.Ordre.ilsbruger_match_kilde` fjernes.** Kolonnen viste, om opslaget var gået på
bruger-id eller initialer. NULL svarer nu til `-1` og en udledt bruger til
`er_udledt = 1`; kun skellet mellem de to match-typer (ca. 52.000 ordrer, 1,4 %, fra
før ca. 2014) kan ikke længere ses. Den risiko, kolonnen advarede om, initialer der
går videre til en anden person, ses ikke i `zz_oper`, og ingen anden rolle har en
tilsvarende kolonne. *Aftager:* skellet mellem match på bruger-id og på initialer
kan ikke genskabes. *Status:* Fastlagt.

## Nøgler ved ændringer i `zz_oper`

**Faktaernes og `dim.ILSVare`'s nøgler genberegnes ikke, når `zz_oper` ændres.** De er
deltadrevne: en delta-kørsel opløser kun de rækker, den genindlæser, og en `full_load`
genberegner alle. `dim.ILSLeverandoer` og `dim.Aftale` stages og opløses i fuld på
hver kørsel, så deres nøgler følger `zz_oper` ved næste kørsel. Har en bruger skiftet
bruger-id siden, kan en `full_load` give en clean code, som `map.ILSBruger` mangler,
fordi map er insert-only. En delta-kørsel af en fakta kan det samme, når den
genindlæser uændrede rækker via en anden tabels ændring (fx en ordrelinje via
ordrehovedet), fordi kandidatlæsningens delta ikke har læst rækkerne igen. Faktaen
eller dimensionen fejler da (frem for at skrive `-1`) med en besked om at køre
`stg_dim_ILSBruger → map_ILSBruger → dim_ILSBruger` med `full_load`. Det gælder alle
roller og kontrolleres af `check_ilsbruger_mapped`. En `full_load` af en ILS-fakta
skal derfor vælge ILSBruger-kæden med i samme kørsel, også i `full_load`; Dagster
kører ikke upstream-assets, der ikke er valgt. Det kan kun ramme værdier, der er
matchet på bruger-id: for initialroller login-id'erne før 2020-06-16, for
kaskaderoller de fleste rækker. Et initialskift giver ingen fejl, fordi map beholder
den gamle clean code. *Aftager:* efter en ændring i `zz_oper` kan
en faktarækkes (eller en `dim.ILSVare`-rækkes) nøgle først ændre sig, når den indlæses
fuldt; for `dim.ILSLeverandoer` og `dim.Aftale` sker det ved næste kørsel. *Status:*
Fastlagt.

## Kendte begrænsninger

**Initialer eller bruger-id, der går videre til en anden person, spores ikke.**
`dim.ILSBruger` er Type 1 og kender kun den nuværende indehaver. Går et bruger-id
videre, giver en `full_load` af faktaen rækker med id'et den nye indehavers nøgle,
mens rækker fra delta-kørsler beholder den gamle. Den `full_load` fejler ikke, fordi
den nye indehaver findes i map. Et bruger-id, der går videre, rammer for initialroller
kun login-id'erne før 2020-06-16 og for kaskaderollerne alle rækker, der er matchet på
bruger-id. `dim.ILSLeverandoer` og `dim.Aftale` opløses i fuld på hver kørsel og får
den nye indehavers nøgle ved næste kørsel. Går et sæt initialer videre, viser alle
rækker med initialerne den nye indehaver efter næste kørsel af `dim_ILSBruger`.
Arkivet viser i dag ingen delte bruger-id'er eller initialer, og det overskriver en
ændret række, så en overtagelse, hvor den gamle brugers række blev rettet, efterlader
intet spor. *Aftager:* en rækkes bruger er den nuværende indehaver af værdien, ikke
nødvendigvis den, der stod på den, da rækken blev skrevet. *Status:* Kendt
begrænsning.

**En udledt bruger, hvis værdi senere optræder i `zz_oper` kun som bruger-id,
overtages ikke.** En udledt bruger har værdien som initialer, så den rigtige bruger
overtager kun rækken, når værdien dukker op som *initialer*. Dukker den op som
bruger-id, bliver den udledte række stående, og delta-kørslerne har allerede koblet
rækker til den. Nye rækker og en `full_load` peger på den rigtige bruger, så den
samme person kan stå under to nøgler: den udledte og den rigtige. *Aftager:* en
udledt bruger (`er_udledt = 1`) kan høre til en person, der også står som rigtig
bruger under et andet bruger-id. *Status:* Kendt begrænsning.
