<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX: Beslutningsnotat om ejerforholdskoblingens nøgle

Begreberne og målemetoden står i [README.md](README.md).

## Baggrund

`Finans.FinanskontoEjerforhold` kobler en finanskonto til et ejerforhold. Koblingen peger på
ejerforholdet med `EjerforholdId`, id'et på én version i `Finans.Ejerforhold`. Den arkiveres, som
kilden har den, i `arc.sydax_finanskonto_ejerforhold`. Udtrækket henter rækker, hvis `RdwTs` er
ændret siden sidste kørsel, og springer rækker uden `FinanskontoId` over: de hører til Prisme-konti.

Kontoplanens staging finder rækken i `arc.sydax_ejerforhold` med koblingens `EjerforholdId`,
tager dens kode `E1` og vælger ejerforholdets aktuelle version.

## Målt

- RDW opdaterer tabellen løbende: `RdwTs` spænder fra tabellens første indlæsning til seneste nat.
- Rækker uden `FinanskontoId` er Prisme-rækker.
- Hver konto har præcis én række, og `(Kildesystem, FinanskontoId, StartDateTime)` er unik.
- `FinanskontoId` er stabil (se [finanskonto_noegle_beslutningsnotat.md](finanskonto_noegle_beslutningsnotat.md)),
  og det samme er `EjerforholdId` (se [ejerforhold_noegle_beslutningsnotat.md](ejerforhold_noegle_beslutningsnotat.md)).
- `FinanskontoEjerforholdId` er ikke målt.

## Beslutning

**Arkivets nøgle er `(Kildesystem, FinanskontoId, StartDateTime)`.** `EjerforholdId` bærer
opslaget af ejerforholdet. `FinanskontoEjerforholdId` bevares som almindelig kolonne, men ingen
join bruger den.
