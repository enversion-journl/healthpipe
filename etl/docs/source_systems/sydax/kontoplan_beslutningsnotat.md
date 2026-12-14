<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Kontoplan: Beslutningsnotat om opbygningen af dim.Kontoplan

## Baggrund

`dim.Kontoplan` er kontoplanen fra SydAX, med én række pr. `FinanskontoId`. Tabellen er bygget på
SydAX' egne strukturer og ikke som en kopi af SAS-tabellen `SydAX_DWH_Kontoplan_med_tekster`.
Koden står i `DSA/SQL/staging/stg_dim_Kontoplan_sydax.py`, stireglen i
`DSA/SQL/common/kontoplan_sti.py`.

Begreber:

- **Kontostrengen** er kontoens dimensionsværdier i SydAX: virksomhedsenhed, afdeling,
  omkostningssted, hovedkonto og flere. `Finans.Finanskonto` peger på dem med AX-nøgler
  (`ve_RECID`, `afd_RECID`, `os_RECID` osv.), der matcher dimensionens `RECID`.
- **Stien** er en række i `Finans.OmkostningsstedHierarki`: `nummer1`-`nummer20` fra roden ned til
  bladet, hvis id er `max_OmkostningsstedId`.
- **Aktuel version**: SydAX versionerer dimensionerne. Samme AX-nøgle går igen i alle versioner;
  den aktuelle er den med den seneste `EndDateTime`.
- **Versions-id**: RDW's id på én version af en dimension, fx `HovedkontoId`. En ny version får
  et nyt id.

## Beslutninger

### Stien går gennem kontoens eget omkostningssted

S-kolonnerne (`s1`-`s20` med tekster), `omkostningssted_niveau` og `dw_ek_Okosted` kommer fra
stien, hvis blad er den aktuelle version af kontoens eget omkostningssted:
`Finanskonto.os_RECID` → `Omkostningssted.RECID` (aktuel version) → `OmkostningsstedId` →
stien med samme `max_OmkostningsstedId`. Hierarkiets arkiv har én række pr. blad (se
[arkiv/omkostningssted_hierarki_noegle_beslutningsnotat.md](arkiv/omkostningssted_hierarki_noegle_beslutningsnotat.md)).
Har et blad alligevel flere rækker, foretrækkes som i fakta en sti, kilden stadig leverer
(`dw_is_deleted = 0`), og derefter en, SydAX ikke har markeret som slettet (`Slettet`). Ingen af
dem kasseres, fordi posteringer peger på omkostningssteder, der kun står i slettede stier.

Afdelingen bruges ikke som reserve. En konto uden omkostningssted, eller med et omkostningssted,
der ikke står i hierarkiet, har tomme S-kolonner og `dw_ek_Okosted = -1`. Kontostrengens
afdeling og virksomhedsenhed står altid i egne kolonner (`afdelingsnummer`, `virksomhedsenhed`),
også når S-kolonnerne er tomme. S-kolonnerne har dermed kun én betydning: omkostningsstedets
plads i SydAX' hierarki.

Står kontostrengens afdeling ikke i omkostningsstedets sti, rettes ingen af dem.
`afdeling_afviger_fra_sti = 1` markerer rækken.

### Fakta beholder linket

`fct.Postering`, `fct.Finanskladdelinje` og `fct.Budget` finder omkostningsstedet gennem
`Finans.FinanskontoOmkostningssted` (linket). Kontoplanen finder det gennem kontostrengen. Linket
og kontostrengen er målt til at give samme omkostningsstednummer for alle konti med et
omkostningssted, så fakta ændres ikke. Kontostrengen er sandheden, hvis de en dag er uenige.

Sammenligningen er på nummeret. Peger et link på en gammel version af omkostningsstedet, som ikke
længere er blad i hierarkiet, finder faktaen ingen sti; det er et opslagsproblem i linket, ikke
en uenighed om omkostningsstedet.

### Hovedkontoen slås op gennem koblingstabellen

Kontoens `hk_RECID` peger ikke på `Hovedkonto.ref_RECID`; de få konti, der finder en hovedkonto
den vej, finder en tilfældig. Hovedkontoen slås derfor op gennem `Finans.FinanskontoHovedkonto`.

### Koblingerne arkiveres råt, og staging slår op

`Finans.FinanskontoHovedkonto`, `Finans.FinanskontoGrupperingAutoriseret` og
`Finans.FinanskontoEjerforhold` arkiveres, som kilden har dem, uden join i udtrækket. Opslagene
sker i staging. En kobling peger på én version med et versions-id (`Hovedkontoid`, `G1Id`,
`EjerforholdId`). Staging finder arkivrækken med det id, tager dens AX-nøgle eller kode og vælger
den aktuelle version. Peger en kobling på en udløbet version, får kontoen den aktuelle versions
tekst og koder.

Opslaget forudsætter, at versions-id'erne i `Finans.Hovedkonto`, `Finans.GrupperingAutoriseret` og
`Finans.Ejerforhold` er stabile, fordi koblingen og dimensionen kan være hentet på forskellige
nætter. Det er målt; tabellernes notater står i [arkiv/README.md](arkiv/README.md). Begynder RDW at
genindlæse en af dem, måles den igen.

### Hovedkontoens koder og tekster

Fra hovedkontoen kommer `hovedkontonummer`, `f1`-`f3`, `d1`, `g1` og deres tekster:

- funktionsteksterne slås op i `Finans.Funktion` på hovedkontoens `f1`-`f3`;
- `tekst_d1` slås op i `Finans.Dranst` på koden (`Dranst.D1 = Hovedkonto.D1`). Kontoens
  `d1_RECID` finder ingen dranst;
- `tekst_g1` slås op gennem `Finans.FinanskontoGrupperingAutoriseret`: koblingens `HovedkontoId`
  → hovedkontoens `ref_RECID` → koblingens nyeste række pr. hovedkonto → `G1Id` → den autoriserede
  grupperings aktuelle version. En kobling på en ældre version af hovedkontoen findes derfor også.
  Opslag på koderne (G1, F1-F3, D1) er kun entydigt for et mindretal af konti. En hovedkonto uden
  kobling giver tom `tekst_g1`; grupperingens tekst bruges ikke i stedet, den står i `tekst_g2`.

### E1 er kontoens eget ejerforhold

`e1` og `tekst_e1` kommer fra `Finans.FinanskontoEjerforhold` og `Finans.Ejerforhold`, som i
SAS-jobbet bag den gamle kontoplan: koblingens `EjerforholdId` → koden `E1` → ejerforholdets
aktuelle version. Afdeling, omkostningssted og virksomhedsenhed har også en `E1`-kolonne, men den
har en anden betydning og bruges ikke.

### dim.Okosted kun for det dybeste niveau

`dw_ek_Okosted` peger på kontoens omkostningssted, stiens blad, i `dim.Okosted` med koden
`<nummer>_NIVEAU_<niveau>`. Der er ingen nøgle pr. S-kolonne; hierarkiets niveauer, forældre og
navne står i `dim.Okosted`.

### Tabellen sletter ingen konti

MERGE'en opdaterer en række, når en værdi er ændret, og indsætter nye konti. Den sletter ikke:
arkiverne beholder konti, som SydAX har fjernet, og fakta peger stadig på dem.

### Ikke med

- SAS-tabellens S-nummerering og `*_fmt`-kolonner. Teksterne står i `tekst_*`.
- `Startdato` og `Slutdato`. De beregnes i data marten af de rå datoer (`aktiv_fra_*`,
  `aktiv_til_*`) og `omkostningssted_niveau`.
- `ACCOUNTNUM`: det er `kontonummer`.
- `orgkode`, `Tekst` og `Kontonr_prisme`.
