<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Beslutningslog — Vareaftaler (fct.AftaleVarePris og leverandørvare-kilderne)

Se [hovedloggen](beslutningslog_principper.md) for principper og
læsevejledning. Dækningen her er ERP-sporet ILS → dimensionel model, afgrænset til
leverandøraftalerne og deres varer, priser og indkøbsstyring (`dim.Aftale`,
`fct.AftaleVarePris`, `dim.Leverandoervare`, `bridge.LeverandoervareILSVare`,
`bridge.AftaleLager`).
Kildesemantikken er afklaret med og verificeret af forretningsekspert i
Strategisk Indkøb (oktober 2026); afsnittet om indkøbsstyring bygger alene på
målinger i data.

## Kildernes rollefordeling

**`laftd` er rygraden; `laftdpris` beriger kun.** Hvilke varer der ligger på
en aftale, afgøres af `laftd` (nøgle: lnr + aftale + vnr). Prisrækker i
`laftdpris` uden en tilhørende aftalelinje medtages ikke; aftalelinjer uden
prisrækker medtages som syntetiske dækningsrækker med tom pris
(`har_prisversion = 0`). *Aftager:* en aftalelinje findes i fakten også før
den har fået sin første prisversion — filtrér på `har_prisversion = 1`, hvis
man kun vil se rigtige prisversioner (det giver paritet med ILS'
referencevisning, som ikke kender prisløse linjer).

**`dim.Aftale` bygges fra aftalehovederne i `lafth`, ikke fra `laftd`.** En
aftale har en række i `dim.Aftale`, så snart ILS har et aftalehoved for den,
også før eller helt uden varelinjer. Ingen af dimensionens kolonner kommer fra
varelinjerne. Bygget fra `laftd` ville en aftale uden varelinjer mangle, og en
indkøbs- eller ordrelinje på den ville få `dw_ek_Aftale = -1`. *Aftager:*
`dim.Aftale` kan indeholde aftaler, der ikke har rækker i `fct.AftaleVarePris`.
*Status:* Fastlagt.

**`laftd`'s egne pris-, pakstr- og lvnr-kolonner er historiske levn og
ignoreres overalt.** Dataprofilering viste, at `laftd.pris##1` kun matcher den
aktuelle pris i `laftdpris` på 0,3 % af linjerne, og `laftd.lvnr##2–3` kun er
udfyldt på ~50 linjer. Alle priser hentes fra `laftdpris`, alle
leverandørvarenumre fra `laftdstam` — det gælder både fakten og
leverandørvare-dimensionens/bridgens kildebillede, inklusive `laftd.lvnr##1`,
som tidligere var en selvstændig primærkilde i hub, dim og bridge.
*Aftager:* migrationen (`20261006_30055`) tømmer `dim.Leverandoervare` og
`bridge.LeverandoervareILSVare` eksplicit (UNKNOWN-rækken/-parret bevares),
og første ordinære kørsel genopbygger dem fuldt fra det aktuelle
kildebillede — entiteter og par, hvis eneste kilde var `laftd`'s
lvnr-kolonner, bliver dermed ikke restaget og udgår. `laftd.vnr` er derimod
IKKE et leverandørvarenummer og er fortsat autoritativ (faktens backbone og
ILSVare-aksen).

## Slot-semantik

**Slots er positionsvise forpakningsvarianter.** `laftdstam.lvnr##N`,
`laftdpris.pris##N` og `laftdpris.pakstr##N` hører sammen pr. position N:
slot N er én forpakningsvariant med eget leverandørvarenummer, egen pris og
egen pakkestørrelse. Samme lvnr går oftest igen på tværs af en rækkes slots,
men kan også skifte inden for rækken. *Aftager:* slot N's
`dw_ek_Leverandoervare_{N}` hører sammen med `pris{N}` og
`pakkestoerrelse{N}` — bland aldrig kolonner på tværs af slots.

**Slots ligger som kolonner, ikke som rækker.** En unpivot til én række pr.
lvnr blev implementeret og siden rullet tilbage: når lvnr##1 og lvnr##2 er
ens (det almindelige tilfælde), gav fan-out'en nærmest identiske "aktuelle"
rækker for samme vare på samme aftale, og koblingen slot-lvnr ↔ slot-pris gik
tabt, fordi alle fire prisslots lå på hver fan-out-række. *Aftager:* grain er
én række pr. prisversion (`bk_prrowid`); skal slots vendes ned på rækker,
gøres det i et view ovenpå fakten — bevidst udskudt, ikke glemt.

**Fakten bærer ingen rå lvnr-kolonner.** Leverandørvarenummeret nås via
`dw_ek_Leverandoervare_1–4` mod `dim.Leverandoervare`, som ejer nummeret.
Samme begrundelse som da `kreditorvarenummer1–3` udgik ved fan-out'en.
*Aftager:* join til dimensionen pr. slot; -1 betyder tomt slot eller
manglende kreditor-CVR i kilden.

## Faktaens entitet og kolonnevalg

**Entiteten bag `dw_ek_AftaleVarePris` er aftalelinjen.** CleanCode-formatet
er `AFTALE_{lnr}_{aftale}_VARE_{vnr}` uden lvnr-komponent — stabil på tværs
af prisversioner. *Aftager:* nøglen identificerer aftalelinjen, ikke en
bestemt forpakningsvariant.

**`maerke`, `linje_start` og `linje_slut` er udgået af fakten.** `maerke`
siger det samme som aftaletypen på `dim.Aftale`; linjens start/slut hører til
aftalelinjen, ikke prisversionen. Linjens start bruges fortsat internt som
`dw_valid_from` på syntetiske rækker. *Aftager:* aftale-attributter læses på
`dim.Aftale`, ikke på fakten.

**Leverandøren nås via `dim.ILSLeverandoer`.** Fakten bærer
`dw_ek_ILSLeverandoer`, og leverandørens CVR ligger på
`dim.ILSLeverandoer.dw_ek_Kreditor` — samme kobling som `fct.Ordre` og
`fct.Indkoeb` bruger. `dw_ek_Kreditor` er udgået af fakten og af
`dim.Aftale`. *Aftager:* for analyser på CVR-niveau joines `fct.AftaleVarePris`
→ `dim.ILSLeverandoer` → `dim.Kreditor`. Se
`etl/docs/source_systems/ils/ils_leverandoer_kobling_beslutningsnotat.md`.

**`kilder`-kolonnen (slot-provenans) er udgået med fan-out'en.** Behovet for
at vide, hvilken kildekolonne en række kom fra, fandtes kun så længe slots
blev vendt ned som rækker. *Aftager:* provenansen er nu strukturel —
kolonnenavnet ER slottet.

## Bridge-kilder og genopbygning

**Bridge-kildeprioriteterne er renummereret kontiguert.** Med `laftd` ude som
par-kilde er ordenen i `bridge_kilder`: laftdstam (1), lgrvare (2),
indkfak (3), pmdm (4), laftdstam_alt (5). *Aftager:* historiske
`bridge_kilder`-strenge med `laftd`/`laftd_alt` forsvinder ved genopbygning.

**Grain-skiftet blev deployet som tømning + fuld genopbygning, ikke
reconciliation.** Migrationen (`20261006_30055`) sletter alle rækker i
`fct.AftaleVarePris` og `map.AftaleVarePris`, tømmer `dim.Leverandoervare`
og `bridge.LeverandoervareILSVare` (UNKNOWN-rækken `dw_ek_Leverandoervare = -1`
hhv. UNKNOWN-parret `(-1, -1)` bevares) og nulstiller staging-checkpoints for
`dim.Leverandoervare`, `bridge.LeverandoervareILSVare` og
`fct.AftaleVarePris`, så første ordinære kørsel selv genopbygger
`dim.Leverandoervare`, `bridge.LeverandoervareILSVare` og
`fct.AftaleVarePris` fuldt fra det aktuelle kildebillede — laftd-sourcede
entiteter udgår dermed. `map.Leverandoervare` tømmes bevidst IKKE: dens
IDENTITY `dw_ek`-værdier refereres af andre fakta (`fct.Fakturalinje`), så at
holde den stabil betyder at genopstagede entiteter får deres gamle nøgler
tilbage; forældede map-rækker, der aldrig refereres igen, er harmløse. Valgt
frem for MERGE-reconciliation, fordi grain-skiftet gjorde alle eksisterende
rækker og map-identiteter forældede, og ERP-sporet alligevel stod foran en
samlet nulstilling. *Aftager:* `dw_sk`-/`dw_ek`-værdier fra før oktober 2026
kan ikke sammenlignes med værdier efter genopbygningen.

## Indkøbsstyring (`bridge.AftaleLager`)

Tallene i dette afsnit er målt på staging-arkivet 18. november 2026.
`arc.ils_lafthsgh` ("Benyttes af") har arkiveret siden 14. juli 2026.

**`arc.ils_lafthsgh` kører uden slettedetektion, fordi ILS ikke sletter
styringsrækker.** `lafthsgh` indlæses fuldt hver kørsel, så arkivet kunne markere
rækker, der forsvinder fra kilden, og `bridge.AftaleLager` og
`dim.Aftale.alle_maa_benytte` ville så følge med, når en styring blev ophævet.
Arkivet sletter aldrig rækker, så sammenlignes `arc.ils_lafthsgh` med
`ext.ils_lafthsgh` på `prrowid`, ses alle rækker, ILS har slettet, siden
arkiveringen startede. Ingen af de 40.945 styringsrækker er forsvundet, selv om
styringen på aftaler i ILS er redigeret i perioden. Samme sammenligning viser, at
ILS i perioden har slettet 26 aftaler i `lafth` og rækker i `rekv` og `lev`, så
sletninger i ILS når frem til udtrækket. *Aftager:* ophæves en styring ved at
slette rækken i ILS, bliver den stående i `bridge.AftaleLager`, og
`alle_maa_benytte` forbliver 0. Det er ikke observeret. Målingen udelukker ikke,
at en bruger fjerner et enkelt sygehus fra en aftale, der stadig findes. Kun 48
aftaler har styring, så vinduet er smalt, og sammenligningen kan gentages når som
helst, fordi den dækker hele perioden fra arkiveringens start. *Status:* Fastlagt.

**ILS rydder ikke styringen op, når en aftale slettes.** 38.978 af
styringsrækkerne (95 %) hører til 1.093 aftaler, som ikke findes i
`arc.ils_lafth`. De ældste er fra 2009, de nyeste fra september 2025. Kun 48
aftaler i ILS har styring (1.967 rækker), og ingen af de 26 aftaler, ILS har
slettet siden juli, havde styring. Styringen overlever altså sin aftale i ILS.
*Aftager:* arkivet beholder hver aftale, det har set, også når ILS siden sletter
den. De 1.093 aftaler blev slettet, før arkiveringen af `lafth` startede
9. juli 2026, så for dem rummer arkivet kun den historiske styring, ikke selve
aftalen. *Status:* Kendt begrænsning.

**ILS sletter inaktive aftaler, ikke kun udløbne.** Alle 26 aftaler, ILS har
slettet siden juli, var inaktive (`aktiv = 0`), og 9 af dem havde `slut` efter
18. november 2026. *Aftager:* en aftale kan forsvinde fra ILS før sin slutdato;
arkivet og `dim.Aftale` beholder den. *Status:* Fastlagt.
