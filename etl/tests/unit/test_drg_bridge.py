# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the DRG bridge/group layer (staging, code dims, groups, fct FKs).

The group-key design: fct.DRGKontakt references a contact's whole set of
diagnoses/procedures with one FK each (dw_ek_DRG{Diagnose,Procedure}Gruppe,
minted in map.DRG*Gruppe); append-only group->code bridges expand a group into
its member codes. SQL builders and the static DDL are tested as text.
"""

import re
from pathlib import Path

import pytest
from DSA.SQL.bridge.bridge_DRGDiagnoseGruppe import INSERT_SQL as DIAG_GRP_INSERT
from DSA.SQL.bridge.bridge_DRGProcedureGruppe import INSERT_SQL as PROC_GRP_INSERT
from DSA.SQL.map.map_DRGDiagnose import INSERT_SQL as MAP_DIAG_SQL
from DSA.SQL.map.map_DRGDiagnoseGruppe import INSERT_SQL as MAP_DIAG_GRP_SQL
from DSA.SQL.map.map_DRGKontakt import INSERT_SQL as MAP_KONTAKT_SQL
from DSA.SQL.map.map_DRGKontaktKlassifikation import INSERT_SQL as MAP_KLASS_SQL
from DSA.SQL.map.map_DRGProcedure import INSERT_SQL as MAP_PROC_SQL
from DSA.SQL.map.map_DRGProcedureGruppe import INSERT_SQL as MAP_PROC_GRP_SQL
from DSA.SQL.staging.drg_bridge_sql import (
    DIAGNOSE_ATTRIBUTES,
    PROCEDURE_ATTRIBUTES,
    build_diagnose_gruppe_stg_sql,
    diagnose_clean_code_sql,
    procedure_clean_code_sql,
)

pytestmark = pytest.mark.unit

_DDL_DIR = Path(__file__).resolve().parents[2] / "infrastructure" / "ddl" / "tables" / "drg"


def _ddl_columns(ddl_file: str, table: str) -> list[str]:
    text = (_DDL_DIR / ddl_file).read_text()
    m = re.search(rf"CREATE TABLE \[\w+\]\.\[{table}\] ?\((.*?)\n\s*\) ON \[PRIMARY\]", text, re.S)
    assert m, f"CREATE TABLE {table} ikke fundet i {ddl_file}"
    return re.findall(r"^\s+\[(\w+)\]", m.group(1), re.M)


# ---------------------------------------------------------------------------
# code clean_codes (code dimensions)
# ---------------------------------------------------------------------------


def test_clean_codes_er_laengde_praefikset():
    assert diagnose_clean_code_sql("a").count("CONCAT(LEN(") == len(DIAGNOSE_ATTRIBUTES)
    assert procedure_clean_code_sql("a").count("CONCAT(LEN(") == len(PROCEDURE_ATTRIBUTES)


# ---------------------------------------------------------------------------
# code staging (per registration, scope-driven)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# group staging: sorted, distinct set-hash per contact + group->member rows
# ---------------------------------------------------------------------------


def test_diagnose_gruppe_stg_hasher_sorteret_saet():
    sql = build_diagnose_gruppe_stg_sql()
    assert "[stg].[DRGKontaktDiagnoseGruppe]" in sql
    assert "[stg].[DRGDiagnoseGruppeMedlem]" in sql
    # sorted, delimited set over the DISTINCT members, hashed
    assert "STRING_AGG" in sql and "WITHIN GROUP (ORDER BY clean_code_DRGDiagnose)" in sql
    assert "'DRGDIAGGRP_'" in sql and "HASHBYTES('SHA2_256'" in sql
    assert "SELECT DISTINCT [clean_code_DRGKontakt], [clean_code_DRGDiagnose]" in sql


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------


def test_dim_diagnose_ddl_matcher_attributterne():
    ddl = _ddl_columns("03_dims.sql", "DRGDiagnose")
    assert ddl == [
        "dw_ek_DRGDiagnose",
        "clean_code_DRGDiagnose",
        *DIAGNOSE_ATTRIBUTES,
        "dw_timestamp_insert",
        "dw_timestamp_update",
    ]


def test_dim_procedure_ddl_matcher_attributterne():
    ddl = _ddl_columns("03_dims.sql", "DRGProcedure")
    assert ddl == [
        "dw_ek_DRGProcedure",
        "clean_code_DRGProcedure",
        *PROCEDURE_ATTRIBUTES,
        "dw_timestamp_insert",
        "dw_timestamp_update",
    ]


# ---------------------------------------------------------------------------
# maps + group bridges are append-only; fct resolves the group FKs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        MAP_DIAG_SQL,
        MAP_PROC_SQL,
        MAP_DIAG_GRP_SQL,
        MAP_PROC_GRP_SQL,
        MAP_KONTAKT_SQL,
        MAP_KLASS_SQL,
        DIAG_GRP_INSERT,
        PROC_GRP_INSERT,
    ],
)
def test_maps_og_gruppe_bridges_er_append_only(sql):
    assert "NOT EXISTS" in sql
    # ordgraenser: kolonnenavne som dw_is_deleted maa ikke udloese tjekket
    assert not re.search(r"\bMERGE\b|\bUPDATE\b|\bDELETE\b", sql, re.I)


def test_fct_merge_udelader_gruppe_fk_men_insert_beholder_dem():
    # A cross-type delta (only one code type changes) must not let the MERGE
    # write the other type's group FK to -1: the group FKs are excluded from the
    # MERGE compare/update (owned by the refresh) but still set on INSERT.
    from DSA.SQL.fct.fct_DRGKontakt import GROUP_FK_COLUMNS
    from DSA.SQL.fct.fct_DRGKontakt import INSERT_SQL as FCT_INSERT
    from DSA.SQL.fct.fct_DRGKontakt import MERGE_SQL as FCT_MERGE

    for col in GROUP_FK_COLUMNS:
        assert f"tgt.[{col}] = src.[{col}]" not in FCT_MERGE  # not in UPDATE set
        assert f"src.[{col}]" not in FCT_MERGE.split("WHEN NOT MATCHED")[0]  # not in EXCEPT
        assert f"[{col}]" in FCT_INSERT  # but new rows carry it


# ---------------------------------------------------------------------------
# registration and DQA
# ---------------------------------------------------------------------------


def test_dqa_subjects_for_begge_gruppe_bridges():
    from dqa.config.dwh_subjects import DWH_SUBJECTS

    tabeller = {s.table for s in DWH_SUBJECTS}
    assert "bridge.DRGDiagnoseGruppe" in tabeller
    assert "bridge.DRGProcedureGruppe" in tabeller
    for t in ("bridge.DRGDiagnoseGruppe", "bridge.DRGProcedureGruppe"):
        subj = next(s for s in DWH_SUBJECTS if s.table == t)
        assert any(c.check_type == "referential_integrity" for c in subj.checks)
