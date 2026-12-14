<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Beslutningslog — Indkøb (fct.Indkoeb)

Se [hovedloggen](beslutningslog_principper.md) for principper og
læsevejledning. Dækningen her er ERP-sporet ILS → dimensionel model, afgrænset til
de bogførte indkøb: `dbo.indkob` → `fct.Indkoeb`. Faktaen er bygget til at kunne
opgøre de samlede indkøb pr. udbudsaftale. Kildesemantikken er afklaret med
forretningsekspert i Strategisk Indkøb (oktober 2026). Tallene nedenfor er målt på
`ils_pro2` for linjer bogført fra 1. januar 2025.

## Kilde

**`dbo.indkob` er kilden; `dbo.indkfak` og MySupply indgår ikke.** `indkob`
indeholder de bogførte indkøb, én række pr. fakturalinje. `indkfak` har ca.
447.000 rækker i alt mod 740.850 i `indkob` alene for 2025 og er efter
forretningens vurdering fakturaer, der endnu ikke er bogført. MySupply-fakturalinjer
bærer hverken ILS-ordrenummer eller aftale på linjeniveau, så de kan ikke fordele
indkøb på aftaler. *Aftager:* faktaen dækker indkøb bogført i ILS. Fakturaer, der
ikke går gennem ILS, findes i `fct.Fakturalinje`. *Status:* Fastlagt.

## Aftalen

**Aftalen er den, der var knyttet til ordrelinjen, da varen blev bestilt.** Det er
ikke den aftale, varen ligger på i dag. *Aftager:* "indkøb pr. aftale" fordeler
efter aftalen på bestillingstidspunktet. *Status:* Fastlagt.

**Aftalenummeret står også direkte på faktaen (`aftale_nummer`).** Af 1.352.944
linjer er 692.660 (3,74 mia. kr.) købt uden aftale, 549.870 (1,73 mia. kr.) har en
aftale med varelinjer, og 110.414 (254,5 mio. kr.) har en aftale, som `dim.Aftale`
ikke har for linjens leverandør. Af de sidste har 91.682 et aftalenummer, der slet
ikke findes blandt aftalerne, og 18.725 et nummer, der kun findes under en anden
leverandør. En aftale er entydig på aftalenummer og leverandør, så det er en anden
aftale, og faktaen slår aldrig op på tværs af leverandører. De sidste syv (0 kr.)
har en aftale uden varelinjer. `dim.Aftale` har også aftaler uden varelinjer, fordi
dimensionen bygges fra aftalehovederne (se
[`beslutningslog_vareaftaler.md`](beslutningslog_vareaftaler.md)).
`dim.Aftale` har kun ét ukendt-medlem (`-1`), så uden aftalenummeret ville "købt
uden aftale" og "aftalen findes ikke" se ens ud. Arkivet bevarer aftaler, som ILS
sletter efter arkiveringens start, så DWH'et finder lidt flere aftaler end kilden.
*Aftager:* `aftale_nummer` tom = købt uden aftale; `aftale_nummer` udfyldt og
`dw_ek_Aftale = -1` = aftalen findes ikke (længere) for linjens leverandør, eller
den kom først efter linjen (se Kendte begrænsninger). *Status:* Fastlagt.

## Dimensionsopslag

**Rekvirenten slås op på lagerets sygehus (`sgh`), ikke på `sgh_rnr`.** `sgh_rnr`
er kun udfyldt på 28 rækker, som ligner fejldata. Opslaget er det samme som i
`fct.Vareudlevering`. *Status:* Fastlagt.

**CVR-niveauet nås via `dim.ILSLeverandoer`, ikke direkte fra faktaen.** Faktaen
bærer `dw_ek_ILSLeverandoer`, og leverandørens CVR ligger på
`dim.ILSLeverandoer.dw_ek_Kreditor`. Så findes der kun én kobling fra
ILS-leverandørnummer til CVR, den samme som `fct.Ordre` bruger. *Aftager:* for
analyser på CVR-niveau joines `fct.Indkoeb` → `dim.ILSLeverandoer` →
`dim.Kreditor`. *Status:* Fastlagt.

**Brugerne kobles til `dim.ILSBruger`.** `bruger` (ajourført af) indeholder
initialer og kobles på dem og ellers på bruger-id, som `dim.ILSVare` gør med
varens opretter. `godkbruger` (godkendt af) kobles på bruger-id og ellers på
initialer, som `fct.Ordre` gør med ordrens opretter. Matcher værdien hverken
initialer eller bruger-id, peger nøglen på en udledt bruger. Faktaen gemmer ikke
de rå brugerværdier. *Aftager:* `-1` betyder, at værdien er tom, over 6 tegn
(herunder CPR-numre) eller en liste; ellers peger nøglen på en rigtig eller
udledt bruger (`er_udledt`). For godkenderen er tom det almindelige. Begrundelsen
og grænsen på 6 tegn står i [`beslutningslog_ilsbruger.md`](beslutningslog_ilsbruger.md).
*Status:* Fastlagt.

**Varenumre, som ILS ikke længere kender, får `dw_ek_ILSVare = -1`.** 2.374
indkøbslinjer i hele faktaen har et varenummer, som ikke findes i `dim.ILSVare`
(yderligere 2 linjer uden varenummer får også -1). Det er historiske varenumre, og
det eneste, vi ved om dem, er selve varenummeret på linjen. De står ikke i ILS'
vareliste, på lager, på en aftale, på en indkøbsfaktura eller i PMDM, så der
findes hverken varenavn, varegruppe, enhed eller andre oplysninger om varen.
`dim.ILSVare` dannes kun af de tabeller, så varenumrene får ingen række. Selv det
nyeste af dem er gammelt: det blev sidst brugt i 2021. Målt samlet for
modtagelser, ordrelinjer, indkøb og udleveringer er 18.151 af 18.172 varenumre
sidst brugt i 2009 eller før, og godt halvdelen har et præfiks (L, LF, S, V
m.fl.). Præfikset er en selvstændig nummerserie, ikke et præfiks foran et
nuværende varenummer, så varen kan ikke findes ved at slå op uden præfikset.
*Aftager:* `dw_ek_ILSVare = -1` på en indkøbslinje betyder en historisk vare, som
kun kendes på varenummeret. Varenummeret står ikke på faktaen; det findes kun i
arkivet (`arc.ils_indkob`). *Status:* Fastlagt.

## Kolonner og beløb

**Beløbsnavnene siger intet om moms.** ILS' udtræk kalder `fakbel` og `prismod`
både "Fakt.beløb" / "Fakt.beløb, mod." og "Beløb excl. moms" / "Nettobeløb". Det er
ikke verificeret, at `prismod` alene afspejler moms, så kolonnerne hedder
`faktureret_beloeb` og `faktureret_beloeb_modificeret`. *Aftager:* antag ikke, at
forskellen mellem de to er moms. *Status:* Foreløbig, indtil betydningen af `prismod`
er verificeret.

**Urealistiske datoer bevares.** Modtagelses- og fakturadatoer har år som 1753 og
5106. Datonøglen peger da på datodimensionens før- eller efter-medlem, mens
`dato_tid_*` viser kildens værdi. *Aftager:* afgræns perioder på datonøglen;
`dato_tid_*` viser, hvad der står i ILS. *Status:* Fastlagt.

**Godkendelsen medtages, selvom kolonnerne i dag er tomme.** `godktid` (sekunder
efter midnat) og `godkstatus` er altid 0. De medtages, så de er klar, når ILS
begynder at udfylde dem. *Aftager:* `dato_tid_godkendelse` står på midnat, indtil
ILS udfylder `godktid`. *Status:* Fastlagt.

**Kolonner, der ikke er efterspurgt, bliver i arkivet.** `rekvbem` (altid tom),
`kto`, `kundeid`, `kundesortimentid`, `batchnr`, `varerabpct`, `klkslet`,
`lagerantal`, `bilag`, `edi_status`, `projnr`, `fakturaenh`, `formaal`, `seqnr`,
`Pro2SrcPDB`, `pro2created` og `pro2modified` findes i `arc.ils_indkob`, men ikke på
faktaen. *Status:* Foreløbig; tilføjes ved behov.

## Kendte begrænsninger

**En dimension, der kommer efter linjen, kobles ikke på bagefter.** Staging tager
kun linjer, hvis række i arkivet er ændret siden sidste kørsel. Kender DWH'et
endnu ikke linjens vare, ordre eller aftale, får linjen `-1`, og den bliver
stående, indtil linjen ændres i ILS, eller faktaen genopbygges med
`mode=full_load`. En mekanisme, der slår `-1` op igen, er fravalgt, fordi
tilfældet er sjældent. At en aftale først senere får varelinjer, giver ikke `-1`,
fordi `dim.Aftale` bygges fra aftalehovederne. *Aftager:* en `-1` kan også
betyde, at dimensionen kom senere. *Status:* Kendt begrænsning.

**Linjer, der slettes i ILS, bliver i faktaen.** Som for alle ILS-tabeller, der
hentes som delta, opdages sletninger ikke. Det vides ikke, om ILS sletter bogførte
linjer. Omkring 3 % af linjerne (40.760) har negativt beløb, så rettelser optræder i
hvert fald også som egne linjer (kreditnotaer eller rabat). *Aftager:* en linje, der er
fjernet i ILS, tælles stadig med. *Status:* Kendt begrænsning, indtil en afstemning
af antal og beløb pr. bogføringsmåned mellem ILS og arkivet viser, om det sker.
