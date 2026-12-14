<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# SydAX-arkivernes nøgler

Mappen samler beslutningerne om nøglen i SydAX-arkiverne, ét notat pr. kildetabel. Denne side
beskriver baggrunden, metoden til at måle, om en nøgle er stabil, og den regel, der gælder for alle
SydAX-arkiver. Tabelnotaterne bruger begreberne herfra.

## Baggrund

Vi udtrækker SydAX fra databasen RDW, et rapporteringslag oven på økonomisystemet Microsoft
Dynamics AX. RDW giver hver række en **surrogatnøgle**, `<Tabel>Id`, som er en IDENTITY-kolonne i
RDW. AX' egen nøgle følger med i `RECID`, `ref_RECID` eller en anden `ref_*`-kolonne. Den kaldes
her en **AX-nøgle**.

RDW indlæser sine tabeller på to måder. Nogle tabeller opdaterer den løbende: kun nye og ændrede
rækker skrives, og resten står urørt. Andre **genindlæser** den fuldt hver nat. Ved en
genindlæsning kan RDW give surrogatnøglen nye værdier, så samme id næste nat peger på en anden
række.

Et arkiv i `arc` genkender kildens rækker på sin merge-nøgle. Er merge-nøglen en surrogatnøgle, der
skifter værdi, går det galt uden fejl: arkivet overskriver en række med en anden rækkes indhold,
eller det får en ny række hver nat. Det samme sker, når to arkiver joines på en surrogatnøgle, og
rækkerne er udtrukket på forskellige nætter.

## Regel

**Et SydAX-arkivs merge-nøgle er en AX-nøgle eller en surrogatnøgle, der er målt stabil. En
stilling eller en surrogatnøgle, RDW tildeler på ny, er aldrig en nøgle.**

1. **AX-nøgle eller målt stabil surrogatnøgle.** AX-nøglen skifter ikke, når RDW genindlæser. En
   surrogatnøgle må kun bære en nøgle, når den er målt efter metoden nedenfor.
2. **Aldrig en stilling.** Et id, der følger rækkens plads i en sortering, eller som RDW tildeler
   på ny ved hver genindlæsning, må hverken være merge-nøgle eller join-nøgle mellem rækker fra
   forskellige nætter. Det må kun bruges i én forespørgsel mod kilden, hvor begge sider kommer fra
   samme indlæsning.
3. **Versionerede tabeller har `StartDateTime` i nøglen.** Har tabellen flere versioner pr.
   AX-nøgle, indgår `StartDateTime` i merge-nøglen.
4. **En ny SydAX-tabel tjekkes, før nøglen vælges.** Har tabellen en AX-nøgle, tjekkes det, at den
   er unik pr. `Kildesystem` og version. Skal en surrogatnøgle bære nøglen, måles den efter metoden nedenfor.
   Genindlæser RDW tabellen hver nat, skal man forvente, at surrogatnøglen ikke holder.
5. **Et nyt indlæsningsmønster kræver et nyt tjek.** Begynder RDW at genindlæse en tabel, som den
   før opdaterede løbende eller lod ligge (trin 1 nedenfor), måles tabellens surrogatnøgle igen.

## Metode

### Trin 1: Hvordan indlæser RDW tabellen?

`RdwTs` er tidspunktet, hvor RDW sidst skrev rækken. Kør forespørgslen mod kilden to-tre nætter i
træk:

```sql
SELECT COUNT(*) AS raekker, MIN(RdwTs) AS min_rdwts, MAX(RdwTs) AS max_rdwts
FROM [<skema>].[<tabel>];
```

| Udfald | Betyder |
|---|---|
| `min_rdwts` og `max_rdwts` er begge seneste nat | RDW genindlæser hele tabellen hver nat |
| `min_rdwts` ligger år tilbage, `max_rdwts` er seneste nat | RDW opdaterer tabellen løbende |
| `max_rdwts` flytter sig ikke fra nat til nat | RDW har ikke indlæst tabellen. Snapshots siger intet om surrogatnøglen, før det sker. Tjek arkivet i stedet (nedenfor) |

`RunId` kan ikke bruges i stedet. Den er 0 i alle rækker i `Finans.OmkostningsstedHierarki`, som
genindlæses hver nat, og NULL i nogle tabeller. `Finans.Hierarki` får nyt `RunId`, uden at `RdwTs`
flytter sig.

### Tjek mod arkivet

Arkiveres tabellen allerede, viser arkivet på én gang, om RDW har genindlæst den, og om en værdi
har fået nyt id. `<forretningsnøgle>` er AX-nøglen eller, hvis tabellen ikke har en, et nummer
eller en tekst.

```sql
SELECT COUNT(*) AS raekker,
       COUNT(DISTINCT [<surrogatnøgle>]) AS antal_id,
       COUNT(DISTINCT [RdwTs]) AS antal_rdwts,
       MIN([RdwTs]) AS foerste_rdwts,
       MAX([RdwTs]) AS seneste_rdwts
FROM [arc].[sydax_<tabel>];

SELECT [Kildesystem], [<forretningsnøgle>],
       COUNT(DISTINCT [<surrogatnøgle>]) AS antal_id,
       COUNT(DISTINCT [StartDateTime]) AS antal_versioner
FROM [arc].[sydax_<tabel>]
GROUP BY [Kildesystem], [<forretningsnøgle>]
HAVING COUNT(DISTINCT [<surrogatnøgle>]) > COUNT(DISTINCT [StartDateTime]);
```

Arkivet gemmer rækkens seneste `RdwTs`. Ligger `foerste_rdwts` år tilbage, har RDW ikke genindlæst
hele tabellen siden. Har alle rækker samme gamle `RdwTs`, er tabellen statisk: RDW har ikke skrevet
den om, siden den blev oprettet. Returnerer den anden forespørgsel rækker, har samme værdi fået et
nyt id uden en ny version, og surrogatnøglen måles efter trin 2. Grupperes der uden `Kildesystem`,
kan et nummer stå med ét id pr. kildesystem. Det er ikke et nyt id.

### Trin 2: Snapshots og kandidatnøgler

Skal en surrogatnøgle bære arkivets nøgle, måles den med snapshots:

- Hver nat, efter RDW's indlæsning, gemmes et fuldt snapshot af tabellen med snapshotdatoen som
  første nøglekolonne.
- Snapshottet er smalt: `Kildesystem`, surrogatnøglen, AX-nøglen, forretningsnøgler som nummeret,
  de kolonner andre tabeller joiner på, `StartDateTime`, `EndDateTime`, `RunId`, `RdwTs` og en
  indholds-hash.
- Indholds-hashen er SHA2_256 over alle de kolonner, arkivet gemmer, undtagen surrogatnøglen,
  `Kildesystem` og RDW's stempler (`RunId`, `RdwTs`, `CreatedOn`, `Modified`, `StartDateTime`,
  `EndDateTime`). Den skifter kun, når rækkens indhold skifter.
- Der skal være mindst tre nætter, hvor RDW har indlæst tabellen, altså to par nætter at
  sammenligne.

En **kandidatnøgle** er en kolonne eller en kombination af kolonner, der kunne være arkivets
merge-nøgle: surrogatnøglen, AX-nøglen eller et nummer. Hver kandidat sammenlignes nat for nat. For
hvert par af nætter (`d0`, `d1`) tælles:

| Mål | Indhold |
|---|---|
| `i_begge` | Nøgler, der står præcis én gang begge nætter |
| `samme_indhold` | Heraf med samme indholds-hash |
| `samme_id` | Heraf med samme surrogatnøgle |
| `flyttet` | Nøgler med nyt indhold, hvor nøglens gamle indhold nu står under en anden nøgle. Det er et **byt** |
| `aendret` | Nøgler med nyt indhold, som ikke står under en anden nøgle. Det er en reel ændring i kilden |
| `ny`, `forsvundet` | Nøgler, der kun findes i `d1`, eller kun i `d0` |
| `dublet` | Nøgler, der står mere end én gang i `d1`. De holdes uden for de andre tal |

Den modsatte retning måles ved at joine de to nætter på surrogatnøglen: Peger samme id på samme
AX-nøgle, samme nummer og samme indhold?

Sådan læses tallene:

- **Stabil nøgle:** `flyttet` er 0, og `samme_indhold` er `i_begge` minus nattens reelle ændringer.
  Enkelte `flyttet` kan være versioner eller rækker med ens indhold under hver sin nøgle. Hundreder
  eller tusinder er byt.
- **Surrogatnøglen følger AX-nøglen:** For AX-nøglen er `samme_id` lig `i_begge`. Er den lavere,
  har samme AX-række fået en ny surrogatnøgle.
- **Surrogatnøglen er en stilling:** Id'et angiver rækkens plads i en sortering, ikke rækken selv.
  Surrogatnøglen har `flyttet` i hundreder eller tusinder, og en stabil kandidat har `samme_id` under
  `i_begge`.
- **Surrogatnøglen tildeles på ny:** `i_begge` er 0, og `ny` og `forsvundet` er hele tabellen.
- **Nøglen står ikke alene:** `dublet` er over 0. Er dubletterne versioner af samme række, skal
  `StartDateTime` med i nøglen.

### Mønstret

Målingen omfattede de SydAX-tabeller, hvor en surrogatnøgle er arkivets merge-nøgle, eller hvor
andre tabeller joiner på surrogatnøglen. I alle målte tabeller fulgte surrogatnøglens stabilitet
RDW's indlæsning: De tabeller, RDW opdaterer løbende, beholdt deres id'er. De tabeller, RDW
genindlæser hver nat, gjorde ikke. De statiske tabeller har ét id pr. værdi i hele arkivets
historik. Udtrækkets konfiguration
(`etl/DSI/mssql/extract/sydax_extract_configs.py`) placerer også `Finans.Finanspostering` blandt de
tabeller, RDW genindlæser hver nat. `FinansposteringId` er ikke målt og regnes for ustabil.

## Tabelnotater

| Kildetabel | Arkiv | Surrogatnøglen | Notat |
|---|---|---|---|
| `Finans.Finanskonto` | `arc.sydax_finanskonto` | Stabil; RDW opdaterer løbende | [finanskonto_noegle_beslutningsnotat.md](finanskonto_noegle_beslutningsnotat.md) |
| `Finans.FinanskontoOmkostningssted` | `arc.sydax_finanskonto_omkostningssted` | Stabil; RDW opdaterer løbende | [finanskonto_omkostningssted_noegle_beslutningsnotat.md](finanskonto_omkostningssted_noegle_beslutningsnotat.md) |
| `Kreditor.Kreditor` | `arc.sydax_kreditor` | Stabil; RDW opdaterer løbende | [kreditor_noegle_beslutningsnotat.md](kreditor_noegle_beslutningsnotat.md) |
| `Finans.Finanskladde` | `arc.sydax_finanskladde` | Stabil; RDW opdaterer løbende | [finanskladde_noegle_beslutningsnotat.md](finanskladde_noegle_beslutningsnotat.md) |
| `Finans.Budgetmodel` | `arc.sydax_budgetmodel` | Stabil; RDW opdaterer løbende | [budgetmodel_noegle_beslutningsnotat.md](budgetmodel_noegle_beslutningsnotat.md) |
| `Finans.BudgetpostStatus` | `arc.sydax_budgetpoststatus` | Stabil; statisk opslagstabel | [budgetpoststatus_noegle_beslutningsnotat.md](budgetpoststatus_noegle_beslutningsnotat.md) |
| `Finans.BudgetbeløbType` | `arc.sydax_budgetbeloebtype` | Stabil; statisk opslagstabel | [budgetbeloebtype_noegle_beslutningsnotat.md](budgetbeloebtype_noegle_beslutningsnotat.md) |
| `Finans.Finanstransaktionstype` | `arc.sydax_finanstransaktionstype` | Stabil; statisk opslagstabel, nummeret er kun unikt pr. `Kildesystem` | [finanstransaktionstype_noegle_beslutningsnotat.md](finanstransaktionstype_noegle_beslutningsnotat.md) |
| `Finans.OmkostningsstedHierarki` | `arc.sydax_omkostningssted_hierarki` | Ustabil; RDW genindlæser hver nat, id'et er en stilling. Nøglen er stiens blad | [omkostningssted_hierarki_noegle_beslutningsnotat.md](omkostningssted_hierarki_noegle_beslutningsnotat.md) |
| `Finans.FinansposteringKreditortransRelation` | `arc.sydax_finanspostering_kreditortrans_relation` | `KreditortransaktionId` er ustabil; RDW genindlæser `Kreditor.Kreditortransaktion` hver nat. Nøglen er `ref_VendTransId` | [finanspostering_kreditortrans_relation_noegle_beslutningsnotat.md](finanspostering_kreditortrans_relation_noegle_beslutningsnotat.md) |
| `Finans.Omkostningssted` | `arc.sydax_omkostningssted` | Stabil; RDW opdaterer løbende. Nøglen er AX-nøglen `RECID` med `StartDateTime` | [omkostningssted_noegle_beslutningsnotat.md](omkostningssted_noegle_beslutningsnotat.md) |
| `Finans.Virksomhedsenhed` | `arc.sydax_virksomhedsenhed` | Nyt id pr. version; RDW opdaterer løbende. Nøglen er AX-nøglen `RECID` med `StartDateTime` | [virksomhedsenhed_noegle_beslutningsnotat.md](virksomhedsenhed_noegle_beslutningsnotat.md) |
| `Finans.FinanskontoHovedkonto` | `arc.sydax_finanskonto_hovedkonto` | Stabil; RDW opdaterer løbende. Bærer ikke nøglen; nøglen er `FinanskontoId` med `StartDateTime` | [finanskonto_hovedkonto_noegle_beslutningsnotat.md](finanskonto_hovedkonto_noegle_beslutningsnotat.md) |
| `Finans.FinanskontoEjerforhold` | `arc.sydax_finanskonto_ejerforhold` | Ikke målt; bærer ikke nøglen. Nøglen er `FinanskontoId` med `StartDateTime` | [finanskonto_ejerforhold_noegle_beslutningsnotat.md](finanskonto_ejerforhold_noegle_beslutningsnotat.md) |
| `Finans.Ejerforhold` | `arc.sydax_ejerforhold` | Stabil; statisk opslagstabel. Nøglen er koden `E1`; staging slår op på `EjerforholdId` | [ejerforhold_noegle_beslutningsnotat.md](ejerforhold_noegle_beslutningsnotat.md) |
| `Finans.Hovedkonto` | `arc.sydax_hovedkonto` | Stabil; RDW opdaterer løbende. Nøglen er AX-nøglen `ref_RECID` med `StartDateTime`; staging slår op på `HovedkontoId` | [hovedkonto_noegle_beslutningsnotat.md](hovedkonto_noegle_beslutningsnotat.md) |
| `Finans.GrupperingAutoriseret` | `arc.sydax_gruppering_autoriseret` | Stabil; RDW opdaterer løbende. Nøglen er AX-nøglen `ref_RECID` med `StartDateTime`; staging slår op på `G1Id` | [gruppering_autoriseret_noegle_beslutningsnotat.md](gruppering_autoriseret_noegle_beslutningsnotat.md) |
| `Finans.FinanskontoGrupperingAutoriseret` | `arc.sydax_finanskonto_gruppering_autoriseret` | Stabil; RDW opdaterer løbende. Nøglen er surrogatnøglen med `StartDateTime` | [finanskonto_gruppering_autoriseret_noegle_beslutningsnotat.md](finanskonto_gruppering_autoriseret_noegle_beslutningsnotat.md) |

Et arkiv, hvis merge-nøgle er en AX-nøgle, og hvor målingen ikke fandt andet at beslutte, har intet
notat.
