<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Beslutningslog — Vareudlevering (fct.Vareudlevering)

Se [hovedloggen](beslutningslog_principper.md) for principper og
læsevejledning. Dækningen her er ERP-sporet ILS → dimensionel model for
udleveringerne fra centrallageret til afdelingerne: `dbo.udlev` →
`fct.Vareudlevering`. Tallene nedenfor er målt på hele `fct.Vareudlevering`.

## Vare

**Varenumre, som ILS ikke længere kender, får `dw_ek_ILSVare = -1`.** 391
udleveringslinjer har et varenummer, som ikke findes i `dim.ILSVare` (yderligere 7
linjer uden varenummer får også -1). Det er historiske varenumre, og det eneste,
vi ved om dem, er selve varenummeret på linjen. De står ikke i ILS' vareliste, på
lager, på en aftale, på en indkøbsfaktura eller i PMDM, så der findes hverken
varenavn, varegruppe, enhed eller andre oplysninger om varen. `dim.ILSVare` dannes
kun af de tabeller, så varenumrene får ingen række. Selv det nyeste af dem er
gammelt: det blev sidst brugt i 2021. Målt samlet for modtagelser, ordrelinjer,
indkøb og udleveringer er 18.151 af 18.172 varenumre sidst brugt i 2009 eller før,
og godt halvdelen har et præfiks (L, LF, S, V m.fl.). Præfikset er en selvstændig
nummerserie, ikke et præfiks foran et nuværende varenummer, så varen kan ikke
findes ved at slå op uden præfikset. *Aftager:* `dw_ek_ILSVare = -1` på en
udlevering betyder en historisk vare, som kun kendes på varenummeret. Varenummeret
står ikke på faktaen; det findes kun i arkivet (`arc.ils_udlev`). *Status:*
Fastlagt.
