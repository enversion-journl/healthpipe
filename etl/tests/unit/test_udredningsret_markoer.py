# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for udredningsrets markoer-lag (US-5, T5.3).

Markoerfacten er haendelsesfacten under fct.Udredningsforloeb: én raekke pr.
leveret markoer, noeglet paa arkivets EGEN mergenoegle, saa fact-raekken og
arkivraekken er 1:1. Det er praecis den 1:1-relation, der goer, at facten
hverken har eller maa have en retireringsrutine — en markoer kan kun retireres
gennem sin egen stagede dw_is_deleted.

SQL'en i map- og fact-modulet rendres én gang ved import, saa den kan
asserteres som tekst uden database — som test_udredningsret_dwh.py (US-4) og
test_drg_dwh.py goer. Den statiske DDL holdes til modulets kolonnetupler OG
til stagingens egne CAST'er, saa staging, fact-SQL og DDL ikke kan drive fra
hinanden.

Spec: docs/source_systems/udredningsret/udredningsret_model.md (afsnit 2, 3.5,
4.1-4.3, 6 og 9; beslutning U5, U6, U7).
"""

import importlib
import re
from pathlib import Path

import pytest
from DSA.SQL.borger_keys.engine import WRITTEN_COLUMNS as BORGER_KEYS_COLUMNS
from DSA.SQL.fct.fct_UdredningsretMarkoer import (
    FACT_COLUMNS,
    FK_DIAGNOSTIK_SQL,
    GRAIN_CHECK_SQL,
    KONTROLTOTAL_SQL,
    STAGED_COLUMNS,
    TAELLER_KONTROL_SQL,
    TARGET_HAS_ROWS_SQL,
)
from DSA.SQL.fct.fct_UdredningsretMarkoer import INSERT_SQL as FCT_INSERT_SQL
from DSA.SQL.fct.fct_UdredningsretMarkoer import MERGE_SQL as FCT_MERGE_SQL
from DSA.SQL.fct.fct_UdredningsretMarkoer import RESOLVE_SQL as FCT_RESOLVE_SQL
from DSA.SQL.fct.fct_UdredningsretMarkoer import UNMAPPED_SQL as FCT_UNMAPPED_SQL
from DSA.SQL.map.map_UdredningsretMarkoer import INSERT_SQL as MAP_MARKOER_SQL
from DSA.SQL.staging.udredningsret_kolonner import (
    MAP_FORLOEB_TABLE,
    MAP_FORLOEBSMARKOER_TABLE,
    MAP_HF_TABLE,
    MAP_MARKOER_TABLE,
    MARKOER_CLEAN_CODE_TYPE,
)
from DSA.SQL.staging.udredningsret_staging_sql import build_stg_fct_markoer_sql
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

pytestmark = pytest.mark.unit

_ETL_DIR = Path(__file__).resolve().parents[2]
_DDL_DIR = _ETL_DIR / "infrastructure" / "ddl" / "tables" / "udredningsret"

AUDIT_KOLONNER = ["dw_timestamp_insert", "dw_timestamp_update"]
ENTITET = "UdredningsretMarkoer"
PK = f"dw_ek_{ENTITET}"
CLEAN_CODE = f"clean_code_{ENTITET}"

MARKOER_MODUL = importlib.import_module("DSA.SQL.fct.fct_UdredningsretMarkoer")
MARKOER_KILDE = Path(MARKOER_MODUL.__file__).read_text(encoding="utf-8")

# Al SQL, modulerne rendrer — GDPR- og lagdelingstjekkene i test_udredningsret_dwh.py
# koerer over dem alle, saa en ny konstant ikke kan slippe uden om reglerne.
MARKOER_SQL = {
    "map_UdredningsretMarkoer.INSERT_SQL": MAP_MARKOER_SQL,
    "fct_UdredningsretMarkoer.UNMAPPED_SQL": FCT_UNMAPPED_SQL,
    "fct_UdredningsretMarkoer.RESOLVE_SQL": FCT_RESOLVE_SQL,
    "fct_UdredningsretMarkoer.GRAIN_CHECK_SQL": GRAIN_CHECK_SQL,
    "fct_UdredningsretMarkoer.TARGET_HAS_ROWS_SQL": TARGET_HAS_ROWS_SQL,
    "fct_UdredningsretMarkoer.MERGE_SQL": FCT_MERGE_SQL,
    "fct_UdredningsretMarkoer.INSERT_SQL": FCT_INSERT_SQL,
    "fct_UdredningsretMarkoer.KONTROLTOTAL_SQL": KONTROLTOTAL_SQL,
    "fct_UdredningsretMarkoer.FK_DIAGNOSTIK_SQL": FK_DIAGNOSTIK_SQL,
    "fct_UdredningsretMarkoer.TAELLER_KONTROL_SQL": TAELLER_KONTROL_SQL,
}


def _ddl_tekst(ddl_file: str) -> str:
    return (_DDL_DIR / ddl_file).read_text(encoding="utf-8")


def _ddl_blok(ddl_file: str, table: str) -> str:
    """Kolonnedelen af ÉN CREATE TABLE-blok.

    Typeassertionerne skal koere mod netop denne blok og ikke mod hele filen:
    fct.Udredningsforloeb og fct.UdredningsretMarkoer deler kolonnenavnet
    helbredsforloeb_id, saa en soegning over hele 04_facts.sql ville blive
    opfyldt af soeskendefactens linje, ogsaa hvis markoerfactens var skrumpet.
    """
    match = re.search(
        rf"CREATE TABLE \[\w+\]\.\[{table}\]\((.*?)\n    \) ON \[PRIMARY\]",
        _ddl_tekst(ddl_file),
        re.S,
    )
    assert match, f"CREATE TABLE {table} ikke fundet i {ddl_file}"
    return match.group(1)


def _ddl_kolonner(ddl_file: str, table: str) -> list[str]:
    """Kolonnenavne i én CREATE TABLE-blok, i DDL-orden."""
    return re.findall(r"^\s+\[(\w+)\]", _ddl_blok(ddl_file, table), re.M)


def _stagede_typer(sql: str) -> dict[str, str]:
    """navn -> CAST-type for hver `CAST(... AS <TYPE>) AS [navn]` i en bygger.

    Stagingens egne CAST'er er facit for factens kolonnetyper: en smallere
    DDL-kolonne ville afkorte vaerdien i MERGE'n uden en fejl.
    """
    return {navn: typ for typ, navn in re.findall(r"AS (N?VARCHAR\(\d+\))\) AS \[(\w+)\]", sql)}


STAGING_SQL = build_stg_fct_markoer_sql()
STAGEDE_TYPER = _stagede_typer(STAGING_SQL)


# ---------------------------------------------------------------------------
# (1) DDL holdes til konstanterne — kolonner OG typer
# ---------------------------------------------------------------------------


def test_fct_ddl_matcher_fact_kolonnerne():
    assert _ddl_kolonner("04_facts.sql", ENTITET) == [
        PK,
        *FACT_COLUMNS,
        *AUDIT_KOLONNER,
        *BORGER_KEYS_COLUMNS,
    ]


def test_fct_kolonner_er_stagede_plus_de_tre_map_noegler():
    """Facten baerer praecis stagingens maal plus de tre noegler, den selv
    oploeser — en ny stg-kolonne skal foeres ind bevidst, ikke glemmes."""
    assert set(FACT_COLUMNS) == set(STAGED_COLUMNS) | {
        CLEAN_CODE,
        "dw_ek_Udredningsforloeb",
        "dw_ek_Helbredsforloeb",
        "dw_ek_Forloebsmarkoer",
    }
    # markoerens egen noegle staar foran de stagede kolonner, saa DDL-ordenen
    # kan udledes af tuplen alene
    assert FACT_COLUMNS[:4] == (
        CLEAN_CODE,
        "dw_ek_Udredningsforloeb",
        "dw_ek_Helbredsforloeb",
        "dw_ek_Forloebsmarkoer",
    )
    # hver staget kolonne findes faktisk i stagingens SELECT — ellers ville
    # RESOLVE'n fejle paa en kolonne, der ikke findes
    for kolonne in STAGED_COLUMNS:
        assert f"[{kolonne}]" in STAGING_SQL, f"{kolonne} stages ikke af build_stg_fct_markoer_sql"
    # koden og datoen ligger i dim.Forloebsmarkoer og dim.Dato — ingen
    # degenererede kopier i facten (spec 4.2)
    for forbudt in ("markoer_kode", "markoer_dato", "f_id", "pk", "borger_opslag"):
        assert forbudt not in FACT_COLUMNS, forbudt
        assert forbudt not in _ddl_kolonner("04_facts.sql", ENTITET), forbudt


def test_fct_ddl_typer_matcher_stagingens_casts_og_clean_code_typen():
    # KUN markoerfactens egen blok: helbredsforloeb_id staar med samme type paa
    # soeskendefacten i den samme fil, saa en filbred soegning ville vaere sand,
    # selv om markoerfactens kolonne var smallere end stagingens CAST
    tekst = _ddl_blok("04_facts.sql", ENTITET)
    # clean_code'en er NULLable paa facten (som paa forloebsfacten), men samme
    # bredde som stagingens og map'ens
    assert f"[{CLEAN_CODE}] {MARKOER_CLEAN_CODE_TYPE} NULL" in tekst
    for navn in ("helbredsforloeb_id", "forloebselement_uuid", "markoer_uuid"):
        assert f"[{navn}] {STAGEDE_TYPER[navn]} NULL" in tekst, navn
    for navn in ("sygehusregion", "bopaelsregion"):
        assert f"[{navn}] {STAGEDE_TYPER[navn]} NULL" in tekst, navn
    assert STAGEDE_TYPER["helbredsforloeb_id"] == "NVARCHAR(50)"
    assert STAGEDE_TYPER["markoer_uuid"] == "NVARCHAR(36)"


# ---------------------------------------------------------------------------
# (2) map er append-only og minter ogsaa de soft-slettede markoerer
# ---------------------------------------------------------------------------


def test_map_minter_ogsaa_soft_slettede_markoerer():
    """D3/spec afsnit 6: en retireret markoer skal BEHOLDE sit dw_ek, saa den
    genoplives paa den SAMME fact-raekke, naar leverancen bringer den tilbage.
    Et dw_is_deleted-filter her ville minte et nyt dw_ek ved genoplivning og
    efterlade den gamle raekke retireret for evigt."""
    assert "dw_is_deleted" not in MAP_MARKOER_SQL


# ---------------------------------------------------------------------------
# (3) UNMAPPED-vaernet: to INNER-opslag, to sentinel-opslag
# ---------------------------------------------------------------------------

# (map-tabel, map'ens PK, opslaget er INNER JOIN i RESOLVE'n)
MAP_OPSLAG = (
    (MAP_MARKOER_TABLE, PK, CLEAN_CODE, True),
    (MAP_HF_TABLE, "dw_ek_Helbredsforloeb", "clean_code_Helbredsforloeb", True),
    (MAP_FORLOEB_TABLE, "dw_ek_Udredningsforloeb", "clean_code_Udredningsforloeb", False),
    (MAP_FORLOEBSMARKOER_TABLE, "dw_ek_Forloebsmarkoer", "clean_code_Forloebsmarkoer", False),
)
OPSLAG_IDS = [m[0] for m in MAP_OPSLAG]


def _unmapped_gren(map_tabel: str) -> str:
    """Den ENE tael-gren i UNMAPPED_SQL, der slaar op i en bestemt map."""
    grene = [
        g for g in FCT_UNMAPPED_SQL.split("(SELECT COUNT(*)") if f"LEFT JOIN {map_tabel} m" in g
    ]
    assert len(grene) == 1, f"{map_tabel} slaas op i {len(grene)} grene, forventede én"
    return grene[0]


def test_unmapped_vaerner_markoerkoden_kun_paa_de_levende_stagede_raekker():
    """Gren (d) maa KUN taelle levende stagede raekker, fordi det er hele den
    population, map.Forloebsmarkoer overhovedet kan daekke: map'en fyldes fra
    stg.dim_Forloebsmarkoer, der bygges over arkivets LEVENDE raekker alene
    (spec 3.4), mens denne staging bevidst baerer levende OG soft-slettede
    raekker (spec 3.5) og danner et clean_code for enhver ikke-blank kode.

    En kode, der paa koerselstidspunktet kun findes paa soft-slettede raekker,
    kan derfor aldrig mintes — og uden graenen ville vaernet hard-faile paa en
    tilstand, INGEN map-koersel kan rette (map'en er append-only, saa et nyt
    forsoeg aendrer intet). Den retirerede markoer lander i stedet paa
    COALESCE(-1); raekken er alligevel slettet, og vaernet gaelder fuldt ud
    igen, saa snart koden leveres levende.

    De tre andre grene har og skal IKKE have graenen — asymmetrien er selve
    beviset: (a) fyldes fra denne stagingtabel selv, (b) fra
    stg.pre_Helbredsforloeb, som ogsaa stager et helbredsforloeb helt uden
    levende raekker, og (c)'s clean_code laeses fra stg.pre_Udredningsforloeb,
    netop den tabel map.Udredningsforloeb mintes fra.
    """
    assert "s.[dw_is_deleted] = 0" in _unmapped_gren(MAP_FORLOEBSMARKOER_TABLE)
    for map_tabel in (MAP_MARKOER_TABLE, MAP_HF_TABLE, MAP_FORLOEB_TABLE):
        assert "dw_is_deleted" not in _unmapped_gren(map_tabel), map_tabel
    assert FCT_UNMAPPED_SQL.count("dw_is_deleted") == 1


# ---------------------------------------------------------------------------
# (4) RESOLVE: INNER for de vaernede noegler, LEFT + COALESCE for sentinelerne
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("map_tabel, map_pk, clean_code, inner", MAP_OPSLAG, ids=OPSLAG_IDS)
def test_resolve_joiner_inner_hvor_noeglen_er_krav_og_left_hvor_minus_1_er_lovlig(
    map_tabel, map_pk, clean_code, inner
):
    """D5.2: markoerens egen noegle og helbredsforloebet er INNER JOINs (vaernet
    ovenfor fanger et miss), mens forloebet og markoerkoden er LEFT JOINs med
    COALESCE(-1) — NULL er dér den lovlige sentinel-situation."""
    join = "INNER JOIN" if inner else "LEFT JOIN"
    assert f"{join} {map_tabel}" in FCT_RESOLVE_SQL, map_tabel
    assert f"src.[{clean_code}]" in FCT_RESOLVE_SQL, clean_code
    if inner:
        assert f"COALESCE({map_pk}" not in FCT_RESOLVE_SQL
    else:
        assert re.search(
            rf"COALESCE\(\w+\.\[{map_pk}\], -1\) AS \[{map_pk}\]", FCT_RESOLVE_SQL
        ), map_pk


# ---------------------------------------------------------------------------
# (5) Load-stier: tomt maal -> TABLOCK, ellers MERGE med EXCEPT
# ---------------------------------------------------------------------------


def test_merge_except_daekker_alle_fact_kolonner_inkl_genoplivning():
    matched = FCT_MERGE_SQL.split("WHEN NOT MATCHED")[0]
    # EXCEPT-blokken og UPDATE SET asserteres hver for sig — ellers ville
    # "tgt.[x] = src.[x]" i UPDATE SET alene opfylde alle tre assertions, og en
    # EXCEPT-liste uden fx dw_is_deleted ville aldrig blive fanget her.
    sammenligning, adskiller, opdatering = matched.partition("THEN\n    UPDATE SET")
    assert adskiller, "WHEN MATCHED har ingen UPDATE SET"
    assert "EXCEPT" in sammenligning
    for kolonne in FACT_COLUMNS:
        assert f"src.[{kolonne}]" in sammenligning, f"{kolonne} mangler i EXCEPT-kilden"
        assert f"tgt.[{kolonne}]" in sammenligning, f"{kolonne} mangler i EXCEPT-maalet"
        assert f"tgt.[{kolonne}] = src.[{kolonne}]" in opdatering, f"{kolonne} opdateres ikke"
    # D5.4: WHEN MATCHED skriver dw_is_deleted fra kilden, saa en markoer,
    # leverancen dropper, retireres — og en, den bringer tilbage, genoplives
    assert "src.[dw_is_deleted]" in sammenligning and "tgt.[dw_is_deleted]" in sammenligning
    assert "tgt.[dw_is_deleted] = src.[dw_is_deleted]" in opdatering
    assert f"ON tgt.[{PK}] = src.[{PK}]" in FCT_MERGE_SQL
    assert f"tgt.[dw_timestamp_update] = {WRITE_TIMESTAMP_UTC}" in FCT_MERGE_SQL


def test_markoerfacten_har_ingen_retireringsrutine():
    """D5.5 — invarianten: hver markoer findes 1:1 i arkivet, staging baerer de
    soft-slettede raekker med i sit scope, og arkivet hard-sletter aldrig. En
    markoer kan derfor KUN retireres gennem sin egen stagede dw_is_deleted, og
    et ekstra retirerings-UPDATE ville retirere raekker, som leverancen stadig
    indeholder. Forloebsfacten har modsat en RETIRE_SQL, fordi et forloeb er en
    GRUPPERING, der kan forsvinde, uden at nogen arkivraekke forsvinder."""
    # DSA.SQL.fct.__init__ binder asset-objektet til samme navn som submodulet,
    # saa modulet skal hentes eksplicit — ikke med `from DSA.SQL.fct import ...`
    forloeb_modul = importlib.import_module("DSA.SQL.fct.fct_Udredningsforloeb")

    assert not hasattr(MARKOER_MODUL, "RETIRE_SQL")
    assert hasattr(forloeb_modul, "RETIRE_SQL"), "soeskende-facten har mistet sin retirering"
    for navn, sql in MARKOER_SQL.items():
        # ingen SQL saetter dw_is_deleted til 1 — kun MERGE'n skriver den, og
        # kun fra kilden
        assert not re.search(r"\[dw_is_deleted\]\s*=\s*1\b", sql), navn
        assert not re.search(r"\bDELETE\b", sql), navn
        if navn != "fct_UdredningsretMarkoer.MERGE_SQL":
            assert not re.search(r"\bUPDATE\b", sql), navn
    # MERGE'n retirerer heller ikke selv: ingen WHEN NOT MATCHED BY SOURCE
    assert "WHEN NOT MATCHED BY SOURCE" not in FCT_MERGE_SQL
    assert FCT_MERGE_SQL.count("UPDATE SET") == 1
    # og asset'et rapporterer ingen retireringstaeller, der kunne foregoegle en
    assert "retireret" not in MARKOER_KILDE
