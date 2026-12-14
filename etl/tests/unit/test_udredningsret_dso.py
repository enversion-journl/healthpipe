# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for udredningsrets DSO-lag (US-6): sync-configs, assets,
praesentationsviews, publish-sensoren og DQA-subjects.

De fejl, testene her vogter, er alle tavse:

* en tabel med raa CPR (``arc.udredningsret_mont``) eller en IDENTITY-mintende
  map-tabel, der glider med i synkroniseringen til DSO;
* en sync, der koeres foer de tabeller, dens FK'er peger paa, findes paa DSO —
  RI-fejl i koerselstid, ikke i test;
* et factview, der holder op med at filtrere ``dw_is_deleted`` (og dermed
  over-taeller mere for hver leverance), eller et view, der faar logik ud over
  det ene praedikat — et JOIN i praesentationslaget er en forretningsregel,
  ingen aftager kan se;
* en sensor, der enten fyrer hver nat (og re-stager 8,2 M arkivraekker for at
  opdage ingenting) eller aldrig kommer ud af et plateau igen;
* et DQA-check eller en DSO-kolonne, der eksponerer CPR-digesten — hvad enten den
  hedder ``clean_code_Helbredsforloeb`` eller baeres som delstreng i
  ``clean_code_Udredningsforloeb``.

Ingen database: DDL asserteres som tekst, sensoren mod en fake-cursor, og
asset-grafen mod Dagsters egen oploesning.

Spec: docs/source_systems/udredningsret/udredningsret_model.md (afsnit 1, 8 og
9; beslutning U5, U9, U10, U13, U15, U16, U18).
"""

import re
from pathlib import Path

import dagster as dg
import pytest
from dqa.config import ALL_SUBJECTS
from dqa.config.udredningsret_subjects import UDREDNINGSRET_SUBJECTS
from dqa.sensors import DQA_AFTER_ETL_SENSOR_SPECS
from DSO.load.sync_configs import UDREDNINGSRET_SYNC_CONFIGS
from DSO.load.sync_udredningsret import all_udredningsret_dso_sync_assets
from sensors.udredningsret_publish_sensor import (
    ARC_SOURCE_TABLES,
    DELIVERY_SIGNATURE_TAG,
    FORLOEB_FACT_TABLE,
    UNRESOLVED_TAG,
    evaluate,
    read_delivery_signature,
)
from tests.utils.ddl_text import read_ddl

pytestmark = pytest.mark.unit

_DDL = Path(__file__).resolve().parents[2] / "infrastructure" / "ddl"
_TABLES_DDL = [
    _DDL / "tables" / "udredningsret" / "03_dims.sql",
    _DDL / "tables" / "udredningsret" / "04_facts.sql",
]

PUBLISH_JOB = "udredningsret_publish_job"

# De fem CPR-frie tabeller, der udgoer den forespoergbare udredningsretsmodel paa
# DSO. Navngivet eksplicit (ikke udledt af configen), saa en tabel der falder ud
# — eller en map/arc-tabel der glider ind — fejler her.
FORVENTEDE_TABELLER = {
    ("dim", "Udredningsforloeb"),
    ("dim", "UdredningsretKlassifikation"),
    ("dim", "Forloebsmarkoer"),
    ("fct", "Udredningsforloeb"),
    ("fct", "UdredningsretMarkoer"),
}

# Facterne, der faar indekserne slaaet fra under bulk-loadet.
BULK_FACTER = {"fct_Udredningsforloeb", "fct_UdredningsretMarkoer"}


# ===========================================================================
# 1. Sync-configs
# ===========================================================================


def test_de_fem_cpr_frie_tabeller_synkroniseres_og_intet_andet():
    """map minter IDENTITY-noegler og er staging-internt; arc.udredningsret_mont
    holder den raa CPR; ext/meta er pipeline-interne. Kun dim/fct maa forlade
    staging, og de synkroniserer den tabel, de selv hedder — ikke en anden."""
    assert {(c.schema, c.table) for c in UDREDNINGSRET_SYNC_CONFIGS.values()} == FORVENTEDE_TABELLER

    for noegle, c in UDREDNINGSRET_SYNC_CONFIGS.items():
        assert c.schema in {"dim", "fct"}, f"{c.table}: skemaet {c.schema} maa ikke synkronisere"
        assert (
            c.source_schema is None and c.source_table is None
        ), f"{c.table}: skal synkronisere den DSA-tabel, den hedder, ikke laese en anden"
        # Config-noeglen ER DSA-asset-navnet (deps i sync-modulet bruger den).
        assert noegle == f"{c.schema}_{c.table}", noegle


def test_primaernoeglerne_er_tabellernes_egne_klyngede_noegler():
    """Egenskabsdimensionen deler PK med forloebsfacten (som DRG's egenskabsdim
    goer med fct.DRGKontakt) — en forkert PK her ville faa MERGE'n til at
    opdatere den forkerte raekke paa DSO."""
    assert {n: c.primary_key for n, c in UDREDNINGSRET_SYNC_CONFIGS.items()} == {
        "dim_Udredningsforloeb": "dw_ek_Udredningsforloeb",
        "dim_UdredningsretKlassifikation": "dw_ek_UdredningsretKlassifikation",
        "dim_Forloebsmarkoer": "dw_ek_Forloebsmarkoer",
        "fct_Udredningsforloeb": "dw_ek_Udredningsforloeb",
        "fct_UdredningsretMarkoer": "dw_ek_UdredningsretMarkoer",
    }


def test_kun_facterne_slaar_indekser_fra_og_kun_paa_bulk_stien():
    """Flaget er dyrt at tage fejl af begge veje: uden det bygger foerste load
    ~57 M tilfaeldige indeksskrivninger paa markoerfacten; med det paa den
    inkrementelle sti ville hver lille delta koste en fuld indeksgenopbygning.

    Grunden til at det ER sikkert er, at begge facter har en enkelt streng-PK og
    derfor rammer den batched sti, hvor flaget kun fyrer paa bulk-loadet
    (``_sync_via_linked_server_batched``: ``if ... and is_bulk_load``). En
    sammensat PK ville flytte dem til den composite sti, der slet ikke kender
    flaget."""
    for noegle, c in UDREDNINGSRET_SYNC_CONFIGS.items():
        forventet_bulk = noegle in BULK_FACTER
        assert c.disable_target_indexes_during_sync is forventet_bulk, noegle
        if forventet_bulk:
            assert isinstance(c.primary_key, str), f"{noegle}: sammensat PK goer flaget inert"


def _tabel_blok(schema: str, table: str) -> str:
    for f in _TABLES_DDL:
        m = re.search(
            rf"CREATE TABLE {schema}\.{re.escape(table)}\s*\((.*?)CONSTRAINT PK_",
            read_ddl(f),
            re.DOTALL,
        )
        if m:
            return m.group(1)
    raise AssertionError(f"ingen CREATE TABLE-blok for {schema}.{table}")


def test_ingen_synkroniseret_tabel_erklaerer_en_cpr_kolonne():
    """Hele GDPR-pointen med laget: dim/fct baerer dw_ek_Borger, aldrig raa CPR,
    og dimensionerne har slet ingen borgernoegle. Her tjekkes kun for raa CPR;
    den hashede form er testen nedenfor. Asserteret mod den DDL, hver
    synkroniseret tabel faktisk oprettes af."""
    for schema, table in FORVENTEDE_TABELLER:
        kolonner = _tabel_blok(schema, table)
        assert "cpr" not in kolonner.lower(), f"{schema}.{table} erklaerer en CPR-lignende kolonne"

    # Kontrolproeve: arkivet, der IKKE synkroniserer, har kolonnen.
    arkiv = read_ddl(_DDL / "sources" / "udredningsret" / "udredningsret_mont.sql")
    assert re.search(
        r"^\s*CPR\s", arkiv, re.MULTILINE
    ), "arkivets CPR-kolonne er vaek — er testen ovenfor stadig meningsfuld?"


def test_forloebets_clean_code_forlader_ikke_dsa():
    """clean_code_Udredningsforloeb er 'UDREDFORL_' + helbredsforloeb_noegle +
    startdato + loebenummer, og helbredsforloeb_noegle ER arkivets SHA2_256 over
    CPR. De 64 hex-tegn staar altsaa ordret i kolonnen: et genberegneligt, stabilt
    pseudonym over CPR — praecis den kategori, §9 holder ude af dqa.Results.
    U18 holder den paa DSA med exclude_columns; falder flaget ud, rejser digesten
    til rapporteringsdatabasen uden at noget andet fejler."""
    for noegle in ("dim_Udredningsforloeb", "fct_Udredningsforloeb"):
        c = UDREDNINGSRET_SYNC_CONFIGS[noegle]
        assert "clean_code_Udredningsforloeb" in c.exclude_columns, noegle
        # Kolonnen SKAL stadig staa i DDL'en: skemaerne valideres som identiske,
        # og paa DSA er den forretningsnoeglen.
        assert re.search(
            r"^\s*clean_code_Udredningsforloeb\s", _tabel_blok(c.schema, c.table), re.MULTILINE
        ), noegle

    # Markoerens clean_code er IKKE beroert: markoer_noegle er en ny hash AF
    # helbredsforloebsnoeglen, ikke noeglen selv — den maa gerne synkronisere.
    assert UDREDNINGSRET_SYNC_CONFIGS["fct_UdredningsretMarkoer"].exclude_columns == []
    for noegle in ("dim_UdredningsretKlassifikation", "dim_Forloebsmarkoer"):
        assert UDREDNINGSRET_SYNC_CONFIGS[noegle].exclude_columns == [], noegle


# ===========================================================================
# 2. Sync-assets: registrering, gruppe og RI-raekkefoelge
# ===========================================================================


def _deps(asset) -> set[str]:
    noegle = next(iter(asset.keys))
    return {k.to_user_string() for k in asset.asset_deps[noegle]}


def _efter_navn() -> dict[str, set[str]]:
    return {a.key.to_user_string(): _deps(a) for a in all_udredningsret_dso_sync_assets}


def test_hver_sync_venter_paa_dso_ddl_en_og_paa_sin_dsa_upstream():
    """En sync ind i en tabel, der ikke findes paa DSO, fejler i koerselstid; en
    sync foer DSA-genopbygningen har fyldt den, publicerer forrige leverance."""
    for asset in all_udredningsret_dso_sync_assets:
        deps = _deps(asset)
        navn = asset.key.to_user_string()
        assert "dso_infra_udredningsret" in deps, navn
        dsa = navn[len("dso_sync_") :]
        assert any(d.lower() == dsa for d in deps), navn


@pytest.mark.parametrize(
    ("fact", "fk_maal"),
    [
        # Forloebsfacten FK'er klassifikationen og deler PK med egenskabsdimensionen.
        (
            "dso_sync_fct_udredningsforloeb",
            (
                "dso_sync_dim_udredningsretklassifikation",
                "dso_sync_dim_udredningsforloeb",
                "dso_sync_dim_borger",
                "dso_sync_dim_organisation",
            ),
        ),
        # Markoerfactens dw_ek_Udredningsforloeb er en FK ind i foraeldrefacten.
        (
            "dso_sync_fct_udredningsretmarkoer",
            (
                "dso_sync_fct_udredningsforloeb",
                "dso_sync_dim_forloebsmarkoer",
                "dso_sync_dim_borger",
                "dso_sync_dim_organisation",
            ),
        ),
    ],
)
def test_facten_synkroniserer_efter_alle_sine_fk_maal(fact, fk_maal):
    """Alle FK-maal skal staa paa DSO foerst, ellers bryder linked-server-upserten RI."""
    deps = _efter_navn()[fact]
    for maal in fk_maal:
        assert maal in deps, maal


# ===========================================================================
# 3. Infrastruktur-assets (tabeller + views paa DSO)
# ===========================================================================


def test_infra_asset_koerer_kun_dim_og_fct_ddl_en_paa_dso(monkeypatch):
    """05_seeds seeder map-tabellerne (som ikke findes paa DSO), og 02_maps minter
    IDENTITY-noegler. Faar nogen af dem foejet sig til listen, staar der
    staging-tabeller paa rapporteringsdatabasen. Asset'et koeres mod en fake, saa
    det er de faktisk udfoerte filer — ikke en beskrivelse — der asserteres."""
    from infrastructure.assets import dso_infrastructure

    udfoerte: list[str] = []
    monkeypatch.setattr(
        dso_infrastructure,
        "execute_sql_file",
        lambda resource, sti, ctx=None, **kw: udfoerte.append(sti),
    )
    fn = dso_infrastructure.dso_infra_udredningsret.op.compute_fn.decorated_fn
    resultat = fn(dg.build_asset_context(), object())

    assert udfoerte == [
        "tables/udredningsret/03_dims.sql",
        "tables/udredningsret/04_facts.sql",
    ]
    assert resultat.metadata["files_executed"] == udfoerte
    # Filerne findes — de springes bevidst over, de er ikke bare uskrevne.
    ddl = _DDL / "tables" / "udredningsret"
    for forbudt in ("02_maps.sql", "05_seeds.sql"):
        assert (ddl / forbudt).exists(), forbudt
        assert not any(forbudt in f for f in udfoerte), f"{forbudt} maa ikke oprettes paa DSO"


def test_infra_asset_er_registreret_i_dso_laget():
    from infrastructure.assets.dso_infrastructure import dso_infra_udredningsret

    from infrastructure import all_dso_assets

    assert dso_infra_udredningsret in all_dso_assets


def test_dette_repo_bygger_ingen_views_over_udredningsretten():
    """Et person-henfoerbart view over udredningsretten ejes af security-views-repoet
    (beslutning U19). Det kan komme ind i stilhed — en mappe eller et view-asset,
    ingen job eller check kigger paa — saa begge led vogtes."""
    from infrastructure import all_dso_assets

    view_mapper = {p.name for p in (_DDL / "views").iterdir() if p.is_dir()}
    assert view_mapper, "ingen views-mapper fundet — er DDL-layoutet aendret?"
    assert "udredningsret" not in view_mapper, "views/udredningsret maa ikke findes (U19)"

    view_assets = {
        key.to_user_string()
        for asset in all_dso_assets
        for key in asset.keys
        if key.to_user_string().startswith("dso_infra_views_")
    }
    assert view_assets, "ingen dso_infra_views_*-assets fundet — er navngivningen aendret?"
    assert "dso_infra_views_udredningsret" not in view_assets


# ===========================================================================
# 5. Publish-jobbet
# ===========================================================================


# ===========================================================================
# 6. Publish-sensoren (ren logik mod fakes — som HAIBA-sensorens tests)
# ===========================================================================


class _FakeCursor:
    """Svarer paa de tre forespoergsler, sensoren stiller.

    ``leverancer`` mapper kildetabel -> registreret leverancetidsstempel (en
    tabel, der mangler i dictet, har arkivet aldrig koert for). ``uafklarede`` er
    antallet af levende forloeb paa dw_ek_Borger = -1, eller None for "facten er
    ikke oprettet endnu"."""

    def __init__(self, leverancer, uafklarede, meta_findes=True):
        self.leverancer = leverancer
        self.uafklarede = uafklarede
        self.meta_findes = meta_findes
        self._resultat = None
        self.set_sql: list[str] = []

    def execute(self, sql, params=None):
        self.set_sql.append(sql)
        if "sys.tables" in sql:
            schema, table = params
            findes = self.meta_findes if schema == "meta" else self.uafklarede is not None
            self._resultat = [(int(findes),)]
        elif "UdredningsretLeverance" in sql:
            assert set(params) == set(ARC_SOURCE_TABLES)
            self._resultat = [(k, v) for k, v in self.leverancer.items()]
        elif "dw_ek_Borger" in sql:
            # Kun LEVENDE raekker paa forloebsfacten: en retireret raekke paa -1
            # bliver aldrig repareret (U9 re-stager den ikke), saa den ville
            # laase gaten over nul for evigt.
            assert "COUNT(*)" in sql
            assert "[dw_ek_Borger] = -1" in sql and "[dw_is_deleted] = 0" in sql
            assert FORLOEB_FACT_TABLE in sql and "UdredningsretMarkoer" not in sql
            self._resultat = [(self.uafklarede,)]
        else:
            raise AssertionError(f"uventet forespoergsel: {sql}")

    def fetchone(self):
        return self._resultat[0]

    def fetchall(self):
        return self._resultat

    def close(self):
        pass


class _FakeMSSQL:
    def __init__(self, leverancer, uafklarede, meta_findes=True, rejser=None):
        self.leverancer = leverancer
        self.uafklarede = uafklarede
        self.meta_findes = meta_findes
        self.rejser = rejser

    def get_connection(self):
        if self.rejser:
            raise self.rejser
        cursor = _FakeCursor(self.leverancer, self.uafklarede, self.meta_findes)

        class _Conn:
            def __enter__(self_indre):
                return self_indre

            def __exit__(self_indre, *exc):
                return False

            def cursor(self_indre):
                return cursor

        return _Conn()


class _FakeInstance:
    """KOErselshistorik for publish-jobbet. ``koersler`` er nyeste foerst."""

    def __init__(self, koersler=()):
        self.koersler = list(koersler)

    def get_run_records(self, filters=None, limit=None):
        oensket = dict(getattr(filters, "tags", None) or {})
        traef = [r for r in self.koersler if all(r["tags"].get(k) == v for k, v in oensket.items())]
        return [
            type(
                "Rec",
                (),
                {
                    "dagster_run": type(
                        "Run",
                        (),
                        {"tags": r["tags"], "status": r.get("status", dg.DagsterRunStatus.SUCCESS)},
                    )()
                },
            )()
            for r in traef[: limit or len(traef)]
        ]


class _FakeContext:
    def __init__(self, instance, run_id="run-abc"):
        self.instance = instance
        self.log = dg.get_dagster_logger()
        self.dagster_run = type("Run", (), {"run_id": run_id, "job_name": "ifdb_dfm_daily_job"})()


def _leverancer(stempel="2026-09-07 03:00:00"):
    return {navn: stempel for navn in ARC_SOURCE_TABLES}


def _signatur(stempel="2026-09-07 03:00:00"):
    return ";".join(f"{navn}={stempel}" for navn in ARC_SOURCE_TABLES)


def _publiceret(signatur, uafklarede_tag=None):
    tags = {DELIVERY_SIGNATURE_TAG: signatur}
    if uafklarede_tag is not None:
        tags[UNRESOLVED_TAG] = str(uafklarede_tag)
    return {"tags": tags}


def _koer(mssql, instance, run_id="run-abc"):
    return evaluate(_FakeContext(instance, run_id), publish_job_name=PUBLISH_JOB, mssql=mssql)


# --- laesningen af lageret --------------------------------------------------


def test_tomt_eller_manglende_leveranceregister_giver_ingen_signatur():
    """En delvis signatur, der tilfaeldigvis sammenlignede ens med en publiceret,
    ville tavst undertrykke en publicering — den maa derfor slet ikke dannes."""
    assert read_delivery_signature(_FakeCursor({}, 0)) is None
    assert read_delivery_signature(_FakeCursor(_leverancer(), 0, meta_findes=False)) is None


# --- gate 1: publicér én gang pr. leverance ---------------------------------


def test_fyrer_for_en_upubliceret_leverance():
    resultat = _koer(_FakeMSSQL(_leverancer(), 0), _FakeInstance())

    assert isinstance(resultat, dg.SensorResult)
    (request,) = resultat.run_requests
    assert request.job_name == PUBLISH_JOB
    assert request.tags[DELIVERY_SIGNATURE_TAG] == _signatur()
    # Foerste publicering baerer ingen taelling — det fravaer er netop det, der
    # giver foerste genopretningsforsoeg et ubetinget forsoeg.
    assert UNRESOLVED_TAG not in request.tags


def test_en_ny_leverance_aabner_gaten_igen():
    instance = _FakeInstance([_publiceret(_signatur("2026-08-31 03:00:00"))])

    assert isinstance(_koer(_FakeMSSQL(_leverancer(), 0), instance), dg.SensorResult)


def test_en_fejlet_publicering_forsoeges_igen_ved_naeste_nattekoersel():
    """Gaten spoerger efter en SUCCESFULD publicering, ikke en anmodet — ellers
    ville run-key-deduplikering strande leverancen til naeste uge. Her betyder det
    mere end for HAIBA: baade kontroltotalen (U13) og omgrupperingsdetektoren
    (U15) fejler publiceringen udad, saa sensoren SKAL kunne gaa ud af den
    tilstand selv. run_key baerer den udloesende koersels id, saa hver nattesucces
    giver hoejst ét forsoeg."""
    mssql, instance = _FakeMSSQL(_leverancer(), 0), _FakeInstance()

    foerste = _koer(mssql, instance, run_id="nat-1")
    anden = _koer(mssql, instance, run_id="nat-2")

    assert isinstance(foerste, dg.SensorResult) and isinstance(anden, dg.SensorResult)
    assert foerste.run_requests[0].run_key != anden.run_requests[0].run_key


# --- gate 2: genopretning mens borgerkaeden stadig afklarer ------------------


@pytest.mark.parametrize(
    ("forrige", "uafklarede", "forventet_tag", "skip_tekst"),
    [
        # SDS leverer ugentligt, kaeden koerer hver nat: en afklaret leverance publiceres ikke igen.
        (None, 0, None, ""),
        # Taellingen, der udloeste forsoeget, bliver baseline for det naeste.
        (None, 412, "412", None),
        (412, 37, "37", None),
        # Nogle forloeb afklares aldrig (previous_ssn): et fladt tal er et plateau.
        (37, 37, None, "stopped resolving"),
        # Flere uafklarede end sidst er ikke fremgang (>=).
        (37, 40, None, ""),
    ],
)
def test_genopretning_koerer_kun_mens_taellingen_falder(
    forrige, uafklarede, forventet_tag, skip_tekst
):
    instance = _FakeInstance([_publiceret(_signatur(), uafklarede_tag=forrige)])

    resultat = _koer(_FakeMSSQL(_leverancer(), uafklarede), instance)

    if forventet_tag is None:
        assert isinstance(resultat, dg.SkipReason)
        assert skip_tekst in str(resultat.skip_message)
    else:
        assert isinstance(resultat, dg.SensorResult)
        assert resultat.run_requests[0].tags[UNRESOLVED_TAG] == forventet_tag


def test_en_databasefejl_skipper_i_stedet_for_at_fejle_ticket():
    mssql = _FakeMSSQL(_leverancer(), 0, rejser=RuntimeError("login timeout"))

    resultat = _koer(mssql, _FakeInstance())

    assert isinstance(resultat, dg.SkipReason)
    assert "login timeout" in str(resultat.skip_message)


# --- wiring -----------------------------------------------------------------


def test_publish_sensorerne_slaar_leverancer_op_i_staging():
    """Uden ressourcen fejler hvert tick, naar sensoren laeser leverancerne."""
    import definitions

    sensors = [
        sensor
        for sensor in definitions.postfixed_sensors
        if [t.job_name for t in sensor.targets] == [PUBLISH_JOB]
    ]
    assert sensors
    assert all(
        sensor.required_resource_keys == frozenset({"mssql_target_staging"}) for sensor in sensors
    )


def test_borgernoeglejobbet_venter_paa_borgerkaeden_ikke_paa_dfm_base_jobbet():
    """Borgernoegle-jobbet skal udloeses efter det job, der koerer sof_patient_dfm ->
    ref_patient_borger -> dim_Borger -> dso_sync_dim_borger. Haenges det paa
    base-jobbet i stedet, publiceres der, foer borgernoeglerne findes."""
    from definitions import dwh_borger_keys_sensor

    assert "ifdb_dfm_daily_job SUCCESS" in dwh_borger_keys_sensor.description


# ===========================================================================
# 7. DQA-subjects (spec afsnit 9)
# ===========================================================================


def _subject_efter_navn():
    return {s.name: s for s in UDREDNINGSRET_SUBJECTS}


def test_subjects_er_registreret_i_all_subjects():
    """ALL_SUBJECTS er det eneste sted, DQA-jobbene bygges fra — et uregistreret
    subject koerer aldrig."""
    registrerede = {s.name: s for s in ALL_SUBJECTS}
    for s in UDREDNINGSRET_SUBJECTS:
        assert registrerede.get(s.name) is s, s.name


def test_intet_check_kan_eksponere_cpr_eller_det_pseudonyme_helbredsforloeb():
    """clean_code_Helbredsforloeb = 'UDREDHF_' + SHA2_256 over CPR: et stabilt
    pseudonym. Afstemningen (nr. 10) BEREGNER den som join-noegle — det er
    lovligt — men ingen check maa vaelge den ud som resultatkolonne, og ingen maa
    naevne arkivets CPR-kolonne overhovedet."""
    for s in UDREDNINGSRET_SUBJECTS:
        for spec in s.checks:
            etiket = f"{s.name}/{spec.name_suffix}"
            assert "examples_sql" not in spec.params, etiket
            for navn, sql in spec.params.items():
                mrk = f"{etiket}/{navn}"
                assert not re.search(r"\[CPR\]|\bcprnr\b", sql, re.IGNORECASE), mrk
                # Den YDERSTE projektion (den eneste SELECT i kolonne 0; CTE'er
                # og subqueries er indrykkede) skal vaere en skalar taelling, saa
                # der ikke kan komme en raekkevaerdi ud af checket.
                ydre = re.findall(r"(?m)^SELECT\s+(.*)", sql)
                assert len(ydre) == 1, f"{mrk}: {len(ydre)} projektioner i kolonne 0"
                assert (
                    ydre[0].upper().startswith(("COUNT(", "ISNULL(SUM("))
                ), f"{mrk}: {ydre[0][:60]}"


def test_markoergrupperne_i_checkene_findes_i_stagingens_egne_grupper():
    """Grupperne skrives af markoer_gruppe_sql fra MARKOER_GRUPPER. Omdoebes en
    gruppe der, ville checket ellers tavst taelle nul for evigt. _gruppe() faelder
    allerede en ukendt gruppe ved import; det, der kan slippe forbi den, er en
    literal skrevet direkte ind i SQL'en — saa der laeses praecis de literaler,
    der staar i et [gruppe]-praedikat (baade '=' og IN), ikke enhver N'...' i
    SQL'en (en fremtidig tekstvaerdi ville ellers faelde testen uden grund)."""
    from DSA.SQL.staging.udredningsret_kolonner import MARKOER_GRUPPE_TEKSTER

    brugte = set()
    for navn in ("udredningsret_flere_endeligt_udredt", "udredningsret_afslutning_og_afbrydelse"):
        (spec,) = _subject_efter_navn()[navn].checks
        praedikater = re.findall(r"\[gruppe\]\s*(?:=\s*N'\w+'|IN\s*\([^)]*\))", spec.params["sql"])
        assert praedikater, f"{navn}: intet [gruppe]-praedikat — er SQL'ens form aendret?"
        for praedikat in praedikater:
            brugte |= set(re.findall(r"N'(\w+)'", praedikat))
    assert brugte, "ingen gruppenavne fundet — er SQL'ens form aendret?"
    for gruppe in brugte:
        assert gruppe in MARKOER_GRUPPE_TEKSTER, gruppe


def test_dqa_sensoren_er_kaedet_paa_publish_jobbet():
    """De ti subjects og de to lineage-udledte fact-subjects ligger alle i
    dqa_dwh_daily_job; den ugentlige tier anmodes for facternes
    referential_integrity."""
    spec = next(
        s for s in DQA_AFTER_ETL_SENSOR_SPECS if s["name"] == "dqa_udredningsret_after_publish"
    )
    assert spec["monitored"] == [PUBLISH_JOB]
    assert spec["daily_job"] == "dqa_dwh_daily_job"
    assert spec["weekly_jobs"] == ["dqa_dwh_weekly_job"]
    assert spec["default_status"] is dg.DefaultSensorStatus.STOPPED


@pytest.mark.parametrize("status", [dg.DagsterRunStatus.FAILURE, dg.DagsterRunStatus.CANCELED])
@pytest.mark.parametrize("unresolved", [0, 37])
def test_genforsoeger_seneste_fejlede_genopretning_foer_borger_gaten(status, unresolved):
    """DSA kan vaere committet, selv om DSO stadig har den gamle publicering."""
    failed = _publiceret(_signatur(), uafklarede_tag=37)
    failed["status"] = status
    instance = _FakeInstance([failed, _publiceret(_signatur(), uafklarede_tag=37)])
    result = _koer(_FakeMSSQL(_leverancer(), unresolved), instance)
    assert isinstance(result, dg.SensorResult)
    assert result.run_requests[0].tags[UNRESOLVED_TAG] == "37"


@pytest.mark.parametrize("status", [dg.DagsterRunStatus.QUEUED, dg.DagsterRunStatus.STARTED])
def test_starter_ikke_en_ekstra_publicering_mens_seneste_koerer(status):
    pending = _publiceret(_signatur())
    pending["status"] = status
    result = _koer(_FakeMSSQL(_leverancer(), 37), _FakeInstance([pending]))
    assert isinstance(result, dg.SkipReason)
    assert "pending" in result.skip_message


def test_fejl_foer_seneste_succes_udloeser_ikke_en_ny_publicering():
    failed = _publiceret(_signatur(), uafklarede_tag=37)
    failed["status"] = dg.DagsterRunStatus.FAILURE
    instance = _FakeInstance([_publiceret(_signatur(), uafklarede_tag=37), failed])
    assert isinstance(_koer(_FakeMSSQL(_leverancer(), 0), instance), dg.SkipReason)


@pytest.mark.parametrize("unresolved_tag", [None, 37])
def test_manglende_fact_er_ukendt_daekning_ikke_nul_uafklarede(unresolved_tag):
    instance = _FakeInstance([_publiceret(_signatur(), uafklarede_tag=unresolved_tag)])
    result = _koer(_FakeMSSQL(_leverancer(), None), instance)
    assert isinstance(result, dg.SkipReason)
    assert "fct.Udredningsforloeb is missing" in result.skip_message
    assert "mode=full_load" in result.skip_message
    assert "every live forloeb resolved" not in result.skip_message
