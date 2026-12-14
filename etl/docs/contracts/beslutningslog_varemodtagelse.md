<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Beslutningslog — Varemodtagelse (fct.Varemodtagelse, dim.Varemodtagelse)

Se [hovedloggen](beslutningslog_principper.md) for principper og
læsevejledning. Dækningen her er ERP-sporet ILS → dimensionel model for
varemodtagelserne: `dbo.ordvlev` → `fct.Varemodtagelse` og transaktionsdimensionen
`dim.Varemodtagelse`. Tallene nedenfor er målt på hele `ils_pro2.dbo.ordvlev`
(11,8 mio. modtagelseslinjer).

## Kilde og grain

**Alle modtagelseslinjer kommer med, også dem uden ordre.** 3.216.432 linjer
(27 %) har ordrenummer 0, og yderligere 321.260 har en ordre, men linjenummer 0.
Strategisk Indkøbs eget udtræk afgrænser til linjer med et linjenummer over 0;
faktaen gør ikke, så summerne stemmer med ILS. *Aftager:* `ordrenummer = '0'` er
en modtagelse uden ordre; afgræns selv på `ordrelinje > 0`, hvis kun modtagelser på
en ordrelinje skal med. *Status:* Fastlagt.

**Modtagelser på annullerede ordrer kommer med.** 12.900 linjer hører til ordrer
med status Sx. *Aftager:* filtrér på `dim.Ordre.ordrestatus`. *Status:* Fastlagt.

## Ordre, ordrelinje og leverandør

**Ordren slås op på sygehus, lager og ordrenummer.** 8.591.206 linjer finder deres
ordrehoved sådan. 134 linjer med et ordrenummer gør ikke: ordren ligger under et
andet lager eller sygehus, eller den findes ikke. De får `dw_ek_Ordre = -1`, men
beholder `ordrenummer`. *Aftager:* `ordrenummer` udfyldt (og ikke `'0'`) med
`dw_ek_Ordre = -1` betyder, at ordren ikke findes på modtagelsens sygehus og lager.
*Status:* Fastlagt.

**Ordrelinjen slås op på sygehus, lager, ordre og linje.** En ordrelinje er entydig
på de fire; på ordre og linje alene er der 6 dubletter i `dbo.ordvare`. 8.233.858 af
de 8.264.428 linjer med både ordre og linje finder deres ordrelinje sådan. De 30.570,
der ikke gør, får `dw_ek_Ordrelinje = -1`, men beholder `ordrenummer` og
`ordrelinje`. Linje 0 betyder ingen ordrelinje, ligesom ordre 0 betyder ingen ordre.
*Aftager:* `ordrelinje` over 0 med `dw_ek_Ordrelinje = -1` betyder, at ordrelinjen
ikke findes på modtagelsens sygehus og lager. *Status:* Fastlagt.

**Leverandøren og leverandørvaren kommer fra ordrehovedet.** `dbo.ordvlev` har
intet leverandørnummer. Faktaen tager leverandøren fra den række i `dbo.ordh`, som
`dim.Ordre` er bygget af, og bærer ikke selv leverandørnummeret. En leverandørvare
er entydig på leverandørens CVR og leverandørvarenummeret, så den kræver også
ordren. Uden ordre er begge -1. *Aftager:* CVR-niveauet nås via
`dim.ILSLeverandoer.dw_ek_Kreditor`. *Status:* Fastlagt.

**Leverandørvarenummeret er sjældent udfyldt.** `lvnr##1` er udfyldt på 158.397
linjer (1,3 %), og er da lig ordrelinjens leverandørvarenummer på 99,7 %.
`lvnr##2`–`lvnr##4` er altid tomme. Er nummeret udfyldt, og har ordrens leverandør et
CVR-nummer, kan parret stadig mangle i `dim.Leverandoervare`, som bygges af MySupply
og andre ILS-tabeller og ikke af modtagelserne; kørslen advarer om de linjer.
*Aftager:* `dw_ek_Leverandoervare = -1` er det normale for en modtagelse.
*Status:* Fastlagt.

**Modtagelserne indlæses igen, når deres ordrehoved eller ordrelinje ændres.** Så får
en modtagelse, der kom ind før sit ordrehoved eller sin ordrelinje, ordre, ordrelinje
og leverandør ved næste kørsel, og et leverandørskifte på ordren slår igennem på
modtagelserne. *Status:* Fastlagt.

## Vare, mængder og datoer

**Varen er den modtagne, ikke den bestilte.** Varenummeret på modtagelsen afviger
fra ordrelinjens på 268 linjer, når der er modtaget en erstatningsvare (`sw_erstat`
er 1 på 441 linjer). *Status:* Fastlagt.

**Varenumre, som ILS ikke længere kender, får `dw_ek_ILSVare = -1`.** 266.799
modtagelseslinjer har et varenummer, som ikke findes i `dim.ILSVare` (yderligere
101 linjer uden varenummer får også -1). Det er 2,3 % af varenumrene på
modtagelserne. Det er historiske varenumre, og det eneste, vi ved om dem, er selve
varenummeret på linjen. De står ikke i ILS' vareliste, på lager, på en aftale, på
en indkøbsfaktura eller i PMDM, så der findes hverken varenavn, varegruppe, enhed
eller andre oplysninger om varen. `dim.ILSVare` dannes kun af de tabeller, så
varenumrene får ingen række. Selv det nyeste af dem er gammelt: det blev sidst
brugt i 2021. Målt samlet for modtagelser, ordrelinjer, indkøb og udleveringer er
18.151 af 18.172 varenumre sidst brugt i 2009 eller før, og godt halvdelen har et
præfiks (L, LF, S, V m.fl.). Præfikset er en selvstændig nummerserie, ikke et
præfiks foran et nuværende varenummer, så varen kan ikke findes ved at slå op uden
præfikset. *Aftager:* `dw_ek_ILSVare = -1` på en modtagelse betyder en historisk
vare, som kun kendes på varenummeret. Varenummeret står ikke på faktaen; det
findes kun i arkivet (`arc.ils_ordvlev`). *Status:* Fastlagt.

**`modtaget_antal` er den modtagne mængde i ordrelinjens enhed.** Pr. ordrelinje er
summen lig ordrelinjens leverede antal (`levant`) på 7.824.762 af 7.824.847 linjer.
165.046 linjer er negative (rettelser), og enkelte værdier er urealistiske, fra
−9,27 mia. til 483,6 mio.; de bevares. *Aftager:* en sum over mange linjer kan være
skævvredet af enkelte fejltastninger. *Status:* Fastlagt.

**`lager_antal` medtages, selvom betydningen er uafklaret.** Den er 0 på 85 % af
linjerne og lig `modtaget_antal` på 459.120 linjer. *Status:* Foreløbig, indtil
betydningen er afklaret.

**Modtagelsestidspunktet er dato plus klokkeslæt.** `levdto` har intet klokkeslæt;
`levklk` er sekunder efter midnat og altid udfyldt. Urealistiske udløbsdatoer (år
1756 og 3032) bevares: datonøglen peger på datodimensionens før- eller
efter-medlem, mens `dato_tid_udloeb` viser kildens værdi. *Aftager:* afgræns
perioder på datonøglen. *Status:* Fastlagt.

**Brugeren slås op på initialer og ellers bruger-id.** `bruger` (ajourført af)
indeholder initialer og kobles til `dim.ILSBruger` på dem og ellers på bruger-id,
som `fct.Indkoeb` gør. Login-id'er står i stedet for initialer indtil 2020-06-16.
Matcher værdien hverken initialer eller bruger-id, peger nøglen på en udledt
bruger. 1,3 % findes hverken som initialer eller bruger-id i `zz_oper` i dag.
*Aftager:* `-1` betyder, at værdien er tom, over 6 tegn eller en liste; ellers
peger nøglen på en rigtig eller udledt bruger (`er_udledt`). Begrundelsen står i
[`beslutningslog_ilsbruger.md`](beslutningslog_ilsbruger.md). *Status:* Fastlagt.

## Dimensionen

**`dim.Varemodtagelse` er en transaktionsdimension.** Den har én række pr.
modtagelseslinje og samme nøgle som faktaen, ligesom `dim.Ordre` og
`dim.Vareudlevering`. En egenskabsdimension med en nøgle sammensat af
kolonneværdierne, som `dim.LagerbeholdningEgenskaber`, passer ikke: `faknr` alene
har 2,09 mio. forskellige værdier, og nøglerne ville skifte, hver gang en kolonne
kom til eller blev fjernet. *Status:* Fastlagt.

**Fakturanummer, batch og lot gemmes umaskeret.** `faknr` er udfyldt på 32 % og er
delvis fritekst ("rettelse", "udlæg", navne). Maskering sker uden for
basismodellen. *Aftager:* behandl `fakturanummer` som fritekst, ikke som en nøgle
til fakturaen. *Status:* Fastlagt.

**Kolonner, der ikke bruges, bliver i arkivet.** `bem` (fritekst uden anvendelige
oplysninger), `lvnr##2`–`lvnr##4` (altid tomme), `seqnr`, `beholdertype` (altid
tom), `pladslagt` (altid 0), `Pro2SrcPDB`, `pro2created` og `pro2modified` findes i
`arc.ils_ordvlev`, men ikke i modellen. *Status:* Foreløbig; tilføjes ved behov.

## Kendte begrænsninger

**Linjer, der slettes i ILS, bliver i modellen.** Som for alle ILS-tabeller, der
hentes som delta, opdages sletninger ikke. *Aftager:* en modtagelseslinje, der er
fjernet i ILS, tælles stadig med. *Status:* Kendt begrænsning.

**Et skift i leverandørens CVR slår først igennem, når modtagelsen, dens
ordrehoved eller dens ordrelinje ændres.** En ændring i ILS' leverandørtabel alene indlæser ikke
modtagelserne igen. *Status:* Kendt begrænsning.
