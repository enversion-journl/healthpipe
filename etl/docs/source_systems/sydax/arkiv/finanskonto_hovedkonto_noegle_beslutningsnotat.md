<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om hovedkontokoblingens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.FinanskontoHovedkonto` kobler en finanskonto til dens hovedkonto. Koblingen peger på
hovedkontoen med `Hovedkontoid`, id'et på én version i `Finans.Hovedkonto`. Den arkiveres, som
kilden har den, i `arc.sydax_finanskonto_hovedkonto`. Udtrækket henter rækker, hvis `RdwTs` er
ændret siden sidste kørsel.

Kontoplanens staging finder rækken i `arc.sydax_hovedkonto` med `HovedkontoId = Hovedkontoid`,
tager dens AX-nøgle `ref_RECID` og vælger hovedkontoens aktuelle version (se
[../kontoplan_beslutningsnotat.md](../kontoplan_beslutningsnotat.md)).

## Målt

- Kontoens `hk_RECID` i `Finans.Finanskonto` peger ikke på `Hovedkonto.ref_RECID`. De få konti,
  der finder en hovedkonto den vej, finder en tilfældig. Ingen anden kolonne i `Finans.Hovedkonto`
  matcher `hk_RECID`.
- Alle konti med en række i koblingen finder deres hovedkonto, og for næsten alle står
  hovedkontonummeret som fjerde led i kontostrengen.
- RDW opdaterer tabellen løbende: Kun en lille del af rækkerne er skrevet seneste døgn, og den
  ældste `RdwTs` ligger år tilbage.
- `FinanskontoHovedkontoid` er tæt fra 1 og op til antallet af rækker. RDW har ikke genindlæst
  tabellen med nye id'er.
- `HovedkontoId` er stabil (se [hovedkonto_noegle_beslutningsnotat.md](hovedkonto_noegle_beslutningsnotat.md)),
  og det samme er `FinanskontoId` (se [finanskonto_noegle_beslutningsnotat.md](finanskonto_noegle_beslutningsnotat.md)).
- Det er ikke målt, om `(Kildesystem, FinanskontoId, StartDateTime)` er unik.

## Beslutning

**Arkivets nøgle er `(Kildesystem, FinanskontoId, StartDateTime)`**, som ejerforholdskoblingens.
Rækker uden `FinanskontoId` hentes ikke, fordi nøglekolonnen ikke kan være NULL. `Hovedkontoid`
bærer opslaget af hovedkontoen. Har en konto to rækker med samme `StartDateTime`, fejler arkivets
MERGE; den ene række overskriver ikke den anden. Sker det, kan `FinanskontoHovedkontoid` bære
nøglen i stedet, fordi den også holder.
