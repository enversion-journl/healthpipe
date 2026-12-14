<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Beslutningslog — Ordrelinje (fct.Ordrelinje)

Se [hovedloggen](beslutningslog_principper.md) for principper og
læsevejledning. Dækningen her er ERP-sporet ILS → dimensionel model for
ordrelinjerne: `dbo.ordvare` → `fct.Ordrelinje`. Faktaen er bygget til
beredskabslageret: hvad er bestilt, men endnu ikke leveret. Tallene nedenfor er
målt på hele arkivet af `dbo.ordvare` (8.020.439 ordrelinjer).

## Kilde og grain

**Én række pr. ordrelinje på sygehus, lager, ordre og linje.** Kombinationen er
entydig i `dbo.ordvare`; på ordre og linje alene er der dubletter. Ingen linjer
mangler ordre- eller linjenummer. *Status:* Fastlagt.

**Faktaen er et akkumulerende snapshot.** `dbo.ordvare` tæller selv bestilt,
leveret og faktureret antal op på linjen. Rækken i faktaen opdateres, efterhånden
som linjen leveres og faktureres, og viser altid linjens seneste tilstand.
*Aftager:* faktaen svarer på "hvordan står linjen nu", ikke på "hvad skete der på
dag X". Modtagelserne pr. dag findes i `fct.Varemodtagelse`. *Status:* Fastlagt.

## Ordrehoved og leverandør

**Ordren slås op på linjens egne sygehus, lager og ordrenummer.** En linje, hvis
sygehus eller lager afviger fra ordrehovedets, finder ikke sit hoved og får
`dw_ek_Ordre = -1`. Det sker for 5 linjer; indlæsningen logger dem med en advarsel
og en tæller. *Aftager:* `dw_ek_Ordre = -1` betyder, at ordren ikke findes på
linjens sygehus og lager. *Status:* Fastlagt.

**Leverandør, aftale, leverandørvare og ordredato kommer fra ordrehovedet.**
`dbo.ordvare` har intet leverandørnummer og ingen ordredato. Linjer uden ordrehoved
får derfor -1 på alle fire. Yderligere 67 linjer har et ordrehoved, hvis leverandør
ikke findes i `dim.ILSLeverandoer`. *Status:* Fastlagt.

**Linjerne indlæses igen, når ordrehovedet eller leverandøren ændres.** En linje,
der kom ind før sit ordrehoved, får ordre, leverandør og ordredato ved næste
kørsel, og et skift i leverandørens CVR slår igennem på linjens leverandørvare.
*Status:* Fastlagt.

**Fragt og gebyr ligger på `fct.Ordre`, ikke på linjerne.** De hører til ordren
som helhed og ville blive talt med én gang pr. linje. *Aftager:* summér fragt og
gebyr fra `fct.Ordre`. *Status:* Fastlagt.

## Mængder og pris

**Bestilt, leveret og faktureret antal er linjens akkumulerede mængder.**
`bestilt_antal`, `leveret_antal` og `faktureret_antal` er `bestant`, `levant` og
`fakant` fra ILS uden omregning. *Status:* Fastlagt.

**`bestilt_ikke_leveret_antal` er de bestilte, endnu ikke leverede varer.** Den er
`bestilt_antal − leveret_antal` på linjer, der ikke er slutleveret, og 0 på
slutleverede linjer. 14.717 linjer er åbne med i alt 29,9 mio. enheder i rest. 93
af dem er overleveret og har en negativ rest. *Aftager:* summen over åbne linjer er
beredskabslagerets "bestilt, ikke leveret". *Status:* Fastlagt.

**De største åbne rester er planlagte leverancer langt ude i fremtiden.** 27,7 mio.
af de 29,9 mio. enheder ligger på linjer oprettet i 2026 med ønsket levering frem
til 2027 — bestillinger, der leveres i portioner over måneder. Kun omkring 100 åbne
linjer er fra før 2025. *Aftager:* afgræns på `dw_ek_Dato_oensket_levering`, hvis kun
det, der skulle være leveret, skal med. *Status:* Foreløbig, indtil det er afklaret,
om beredskabslageret skal tælle fremtidige leverancer.

**`pris_pr_basisenhed` er enhedsprisen og summeres ikke.** *Status:* Fastlagt.

## Flag

**Flagene er 0, når ILS ikke har udfyldt dem.** `er_slutleveret`,
`er_slutfaktureret` og `er_haster` er aldrig NULL. `priskontrol` bevares som kode;
en tom værdi bliver NULL. *Status:* Fastlagt.

## Datoer

**Faktaen har tre datoroller: ordredato, ønsket leveringsdato og
oprettelsesdato.** Ordredatoen kommer fra ordrehovedet. Oprettelsestidspunktet er
`oprdto` plus `oprtid` (sekunder efter midnat). 1.664 linjer har ingen ønsket
leveringsdato. *Status:* Fastlagt.

**Den oprindelige leveringsdato findes ikke i ILS.** `dbo.ordvare` gemmer kun den
aktuelle leveringsdato, ILS' ændringslog logger ikke ændringer af den, og
leveringsplanen `dbo.ordvpl` er en opdeling af linjen i delleverancer (findes på
0,07 % af linjerne), ikke en historik over datoer. *Status:* Fastlagt.

**Urealistiske datoer bevares.** 61 ønskede leveringsdatoer ligger efter
datodimensionens interval (op til år 9021) og 10 før (ned til 1753). Datonøglen
peger på datodimensionens før- eller efter-medlem, mens `dato_tid_*` viser kildens
værdi. *Aftager:* afgræns perioder på datonøglen. *Status:* Fastlagt.

## Rekvirent, vare og aftale

**Rekvirentens sygehus er linjens sygehus.** `sgh_rnr` (rekvirentens sygehus) er
tom på alle linjer i ILS, så nøglen bygges af linjens `sgh` og `rnr`. Har linjen
intet rekvirentnummer (1,4 mio. linjer), peger nøglen på sygehuset. 20 linjer har
en rekvirent, som Rekvirent-codesystemet ikke kender. *Aftager:* en rekvirent på
sygehusniveau betyder, at linjen ikke har et rekvirentnummer. *Status:* Fastlagt.

**Varenumre, som ILS ikke længere kender, får `dw_ek_ILSVare = -1`.** 28
ordrelinjer har et varenummer, som ikke findes i `dim.ILSVare`. Det er historiske
varenumre, og det eneste, vi ved om dem, er selve varenummeret på linjen. De står
ikke i ILS' vareliste, på lager, på en aftale, på en indkøbsfaktura eller i PMDM,
så der findes hverken varenavn, varegruppe, enhed eller andre oplysninger om
varen. `dim.ILSVare` dannes kun af de tabeller, så varenumrene får ingen række.
Selv det nyeste af dem er gammelt: det blev sidst brugt i 2021. Målt samlet for
modtagelser, ordrelinjer, indkøb og udleveringer er 18.151 af 18.172 varenumre
sidst brugt i 2009 eller før, og godt halvdelen har et præfiks (L, LF, S, V
m.fl.). Præfikset er en selvstændig nummerserie, ikke et præfiks foran et
nuværende varenummer, så varen kan ikke findes ved at slå op uden præfikset.
*Aftager:* `dw_ek_ILSVare = -1` på en ordrelinje betyder en historisk vare, som
kun kendes på varenummeret. Varenummeret står ikke på faktaen; det findes kun i
arkivet (`arc.ils_ordvare`). *Status:* Fastlagt.

**Leverandørvaren kobles kun, når ILS stadig kender parret.** Nøglen er
ordrehovedets leverandør-CVR og linjens leverandørvarenummer. 2,98 mio. linjer
(37 %) får -1, næsten alle ældre linjer: varenumre, som leverandøren ikke længere
fører, og fritekst i `lvnr` ("Februar 2026", "Serienummer: …"). Nye linjer kobles på
95 %. *Aftager:* -1 betyder, at leverandørvaren ikke kan bestemmes ud fra linjen.
*Status:* Fastlagt.

**Aftalen kobles kun, når ILS stadig kender den.** En aftale er entydig på
ordrehovedets leverandør og aftalenummeret. ILS sletter udløbne aftaler, så 6,86
mio. linjer (86 %) får -1, næsten alle ældre linjer; nye linjer kobles på 99,9 %.
Aftalenummeret står også direkte på faktaen (`aftale_nummer`), som på
`fct.Indkoeb`. *Aftager:* `aftale_nummer` tom = købt uden aftale; `aftale_nummer`
udfyldt og `dw_ek_Aftale = -1` = aftalen findes ikke (længere) for linjens
leverandør. *Status:* Fastlagt.

## Kendte begrænsninger

**Linjer, der slettes i ILS, bliver i modellen.** Som for alle ILS-tabeller, der
hentes som delta, opdages sletninger ikke. *Status:* Kendt begrænsning.

**Nogle leverandørvarer findes i nøgletabellen, men ikke i dimensionen.** 25.098
linjer peger på 170 leverandørvarer, som `map.Leverandoervare` har tildelt en
nøgle, men som ikke findes i `dim.Leverandoervare`. Hullet ligger i
Leverandoervare-kæden og rammer alle fakta, der slår leverandørvaren op.
*Aftager:* et join til `dim.Leverandoervare` mister de linjer; brug LEFT JOIN.
*Status:* Kendt begrænsning.
