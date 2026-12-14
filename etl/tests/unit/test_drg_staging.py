# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the DRG staging SQL builders.

The builders are pure functions, so the SQL's structure — clean_code rules,
GDPR guarantees, delta propagation, sentinel handling, carrying-contact
logic — is asserted without a database.
"""

import pytest
from DSA.SQL.staging.drg_kontakt_kolonner import (
    PRE_COLUMN_NAMES,
    PRE_COLUMNS,
    StgColumn,
    clean_code_sql,
)
from DSA.SQL.staging.drg_staging_sql import (
    build_forloeb_kontroltotal_sql,
    build_pre_stg_batch,
    build_pre_stg_sql,
    build_stg_dim_sql,
    build_stg_fct_sql,
    create_borger_cpr_lookup_tables_sql,
    create_organisation_sor_lookup_table_sql,
)

pytestmark = pytest.mark.unit


# ---------------------------------------------------------------------------
# clean_code-regler
# ---------------------------------------------------------------------------


def test_clean_code_bygges_af_leverancetype_takstsystem_og_uuid_aldrig_cpr():
    for lt in ("DRG", "DRGPSYK"):
        code = clean_code_sql(lt)
        assert f"'DRGKONTAKT_{lt}_'" in code
        assert "takstsystem" in code
        assert "KONTAKT_VAERDI" in code
        assert "CPR" not in code.upper().replace("KONTAKT_VAERDI", "")


def test_clean_code_skelner_leverancetyper():
    """De to leverancetyper traekker KONTAKT_VAERDI fra samme nationale
    noeglerum, og disjunkthed paa tvaers er hverken maalt eller haandhaevet —
    uden leverancetype i koden ville et delt uuid dele dedup-partition, og
    den ene kontakt ville blive kasseret lydloest."""
    assert clean_code_sql("DRG") != clean_code_sql("DRGPSYK")
    sql = build_pre_stg_sql(delta=False)
    assert "'DRGKONTAKT_DRG_'" in sql
    assert "'DRGKONTAKT_DRGPSYK_'" in sql


# ---------------------------------------------------------------------------
# GDPR: ingen raa CPR i nogen stg-tabel
# ---------------------------------------------------------------------------


def test_ingen_cpr_kolonne_i_pre_kolonnesaettet():
    assert not [n for n in PRE_COLUMN_NAMES if "cpr" in n.lower()]


def test_pre_sql_resolver_borger_men_stager_aldrig_cpr():
    sql = build_pre_stg_sql(delta=False)
    # CPR bruges KUN i join-/CASE-udtryk — aldrig som selvstaendig staged kolonne
    assert "AS [dw_ek_Borger]" in sql
    assert "AS [borger_opslag]" in sql
    assert "AS [CPR]" not in sql and "AS [cpr]" not in sql
    assert "AS [CPRnummer]" not in sql


def test_dim_sql_har_hverken_cpr_eller_borgernoegle():
    sql = build_stg_dim_sql()
    assert "cpr" not in sql.lower()
    assert "dw_ek_Borger" not in sql  # borgernoeglen hoerer til fct-siden


# ---------------------------------------------------------------------------
# Borger-opslag
# ---------------------------------------------------------------------------


def test_borger_opslag_bruger_tidligere_cpr_som_fallback():
    lookup = create_borger_cpr_lookup_tables_sql()
    assert "[cpr_nummer]" in lookup and "[tidligere_cpr]" in lookup
    assert "MIN([dw_ek_Borger])" in lookup  # deterministisk kollaps over T2-raekker
    sql = build_pre_stg_sql(delta=False)
    # fallback-raekkefoelgen: primaer foer tidligere_cpr foer -1
    assert "COALESCE(b.[dw_ek_Borger], bt.[dw_ek_Borger], -1)" in sql


# ---------------------------------------------------------------------------
# Delta-propagation paa tvaers af tabeller
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Gen-oploesning af dw_ek_Borger = -1
# ---------------------------------------------------------------------------


def test_delta_scope_og_select_into_er_een_batch_uden_row_counts():
    """Checkpointet er en bundet parameter, saa batchen koerer i sp_executesql,
    og dens temp-tabeller lever kun i den — scope og SELECT INTO deler batch.
    SET NOCOUNT ON: mssql-python taber en fejl efter en saetning med row count."""
    sql = build_pre_stg_batch(delta=True)

    assert sql.startswith("SET NOCOUNT ON;")
    assert sql.index("INTO #delta_kontakt") < sql.index("INTO [stg].[pre_DRGKontakt]")
    assert sql.index("INSERT INTO #uoploest_borger") < sql.index("INTO [stg].[pre_DRGKontakt]")


def test_delta_filter_gen_stager_uoploeste_kontakter_i_begge_grene():
    """Baade somatik og psyk skal med — en psyk-kontakt paa -1 er lige saa
    permanent som en somatisk."""
    sql = build_pre_stg_sql(delta=True)

    assert sql.count("FROM #uoploest_borger ub") == 2
    # Joinet gaar paa forretningsnoeglen, ikke paa dw_ek: pre_stg kender kun
    # clean_code, og fct baerer den med et unikt indeks.
    assert "ub.[clean_code] =" in sql


def test_checkpointet_er_en_bundet_parameter():
    """Checkpointet flettes aldrig ind i SQL'en; det bindes som @since."""
    sql = build_pre_stg_batch(delta=True)
    assert sql.count("?") == 1
    assert "DECLARE @since DATETIME2(7) = ?;" in sql


# ---------------------------------------------------------------------------
# Dedup og grain
# ---------------------------------------------------------------------------


def test_dedup_partitionerer_paa_clean_code_med_deterministisk_orden():
    sql = build_pre_stg_sql(delta=False)
    assert "PARTITION BY [clean_code_DRGKontakt]" in sql
    assert "ORDER BY [dw_timestamp_update] DESC, [kontakt_uuid] ASC" in sql
    assert "WHERE [rn] = 1" in sql
    assert "UNIQUE CLUSTERED INDEX" in sql  # grain haandhaeves fysisk


# ---------------------------------------------------------------------------
# SOR-opslag pr. rolle
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Forloebsmaal paa baerende kontakt
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Faelles kolonnesaet somatik/psyk (én samlet fact)
# ---------------------------------------------------------------------------


def test_kolonnenavne_er_unikke_og_uden_aeoeaa():
    assert len(set(PRE_COLUMN_NAMES)) == len(PRE_COLUMN_NAMES)
    for name in PRE_COLUMN_NAMES:
        assert not set(name) & set("æøåÆØÅ"), name


def test_stgcolumn_select_udtryk_og_null_pr_leverancetype():
    col = StgColumn("x", "k.[A]", None, "INT")
    assert col.select_for("DRG") == "CAST(k.[A] AS INT) AS [x]"
    assert col.select_for("DRGPSYK") == "CAST(NULL AS INT) AS [x]"


# ---------------------------------------------------------------------------
# FHIR-oprettelse af ukendte CPR (to-pass)
# ---------------------------------------------------------------------------


def test_fhir_tier_uden_takstsystemer_roerer_ikke_arkivet():
    """Tomt manifest = ingen nye CPR'er. Arkivet maa ikke scannes."""
    from DSA.FHIR.Patient.Patient_DRG import classify_cprs

    class _Res:
        def get_connection(self):
            raise AssertionError("maa ikke aabne en forbindelse")

    assert classify_cprs(_Res(), "DRG", []) == {"A": [], "B": [], "C": []}


def test_cpr_joines_uden_trunkerende_laengdecast():
    """CAST(cpr AS NVARCHAR(10)) ville stille trunkere en defekt 11+-tegns
    vaerdi og kunne fejl-matche en anden persons noegle. En for lang vaerdi
    skal bare ikke matche (-1)."""
    sql = build_pre_stg_sql(delta=False)
    # leverance-siden af borger-joinet maa aldrig laengdecastes
    assert "b.[cpr] = LTRIM(RTRIM(" in sql and "bt.[cpr] = LTRIM(RTRIM(" in sql
    assert "b.[cpr] = CAST(" not in sql and "bt.[cpr] = CAST(" not in sql
    from DSA.FHIR.Patient.Patient_DRG import CPR_SQL, SOURCES

    for kontakt_table, cpr_column in SOURCES.values():
        rendered = CPR_SQL.format(
            kontakt_table=kontakt_table, cpr_column=cpr_column, takstsystemer="?"
        )
        assert f"CAST([{cpr_column}]" not in rendered


def test_kontroltotal_identificerer_baerere_af_egenskab_ikke_maal():
    """Et forloeb hvis maal alle er blanke (TRY_CONVERT -> NULL) skal stadig
    taelle i flere-baerende-checket — ellers slipper to tungeste-kontakter paa
    samme forloeb igennem, netop naar leverancen ogsaa mangler prisen."""
    sql = build_forloeb_kontroltotal_sql()
    flere_del = sql.split("[forloeb_med_flere_baerende]")[0]
    assert "[TUNGESTE_DRGKONTAKT] = '1'" in flere_del
    assert "forloeb_totalpris] IS NOT NULL" not in sql
    psyk_flere = sql.split("UNION ALL")[1].split("(SELECT COUNT(*)")[1]
    assert "[arc].[drgpsyk_forloeb]" in psyk_flere
    assert "forloeb_pris_psykiatriforloeb] IS NOT NULL" not in sql


def test_forloebsmaal_baeres_kun_fra_levende_forloebsraekker():
    """Et forloeb SDS har trukket tilbage soft-slettes i arc, men raekken
    bliver liggende — uden filteret ville dens oekonomi fortsat blive baaret
    paa kontakten. Fact-join og kontroltotal skal filtrere ens, ellers
    melder kontrollen falsk afvigelse."""
    fct = build_stg_fct_sql()
    assert fct.count("[dw_is_deleted] = 0") == 2  # begge forloebs-joins
    kontrol = build_forloeb_kontroltotal_sql()
    # Alle tre arc-forloebs-joins filtrerer levende raekker: de to maal-joins
    # (DRG + psyk) og psyk-baerer-taellingen. DRG-baerer-taellingen filtrerer
    # paa alias k ([arc].[drg_kontakt]), saa den taelles ikke her.
    assert kontrol.count("f.[dw_is_deleted] = 0") == 3


def test_baerer_check_maales_i_arc_paa_tvaers_af_batches():
    """En baerer-dublet kan opstaa paa tvaers af to delta-koersler — stg ser
    kun sin egen batch, men arc ser begge. Checket skal derfor taelle
    levende arc-kontakter, scoped til de stagede forloeb."""
    sql = build_forloeb_kontroltotal_sql()
    flere_del = sql.split("[forloeb_med_flere_baerende]")[0]
    assert "[arc].[drg_kontakt]" in flere_del
    assert "k.[dw_is_deleted] = 0" in flere_del


def test_org_opslag_medtager_kun_levende_organisationer():
    """Skemaet garanterer kun kode-unikhed for levende raekker: en udgaaet
    organisations kode kan genudstedes under ny noegle, og uden filteret ville
    det unikke index paa #organisation_sor faelde hele koerslen — og nye fakta kunne
    resolvere til den udgaaede organisation."""
    sql = create_organisation_sor_lookup_table_sql()
    assert "[dw_is_deleted] = 0" in sql


def test_kontroltotal_sammenligner_null_sikkert():
    """Maal-sammenligningen skal vaere NULL-sikker (EXCEPT) frem for en
    magisk sentinel-vaerdi, der selv kunne forekomme som aegte maal."""
    sql = build_forloeb_kontroltotal_sql()
    assert "EXCEPT" in sql
    assert "-999999999" not in sql


def test_pre_stg_stager_eksplicit_kolonneliste():
    """SELECT * ville stage hjaelpekolonner (rn) og goere tabellens form
    afhaengig af subquery-detaljer; kolonnelisten afledes af mappingen."""
    sql = build_pre_stg_sql(delta=False)
    assert "ALTER TABLE" not in sql
    ydre = sql.split("INTO")[0]
    assert "[clean_code_DRGKontakt]" in ydre and "[rn]" not in ydre


def test_dim_kolonneliste_afledes_af_mappingens_flag():
    from DSA.SQL.staging.drg_kontakt_kolonner import DIM_ATTRIBUTE_NAMES

    assert set(DIM_ATTRIBUTE_NAMES) <= {c.name for c in PRE_COLUMNS}
    assert "drg_kode" in DIM_ATTRIBUTE_NAMES and "koen" in DIM_ATTRIBUTE_NAMES
    # opslags-input og raa maal hoerer IKKE i dimensionen
    for name in ("sygehus_sor", "pris_drg_raa", "ind_tidspunkt", "kontakt_uuid"):
        assert name not in DIM_ATTRIBUTE_NAMES
