# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the DRG map/dim/fct layer.

SQL builders and constants are tested as text (no database); the static DDL
is held to the column mapping the same way the archive DDL is held to
drg_datasets.py, so mapping, staging, dimension SQL and DDL cannot drift.
"""

import re
from pathlib import Path

import pytest
from DSA.SQL.borger_keys.engine import WRITTEN_COLUMNS as BORGER_KEYS_COLUMNS
from DSA.SQL.dim.dim_DRGKontakt import ATTRIBUTES as EGENSKABER_ATTRIBUTES
from DSA.SQL.dim.dim_DRGKontaktKlassifikation import ATTRIBUTES as KLASS_DIM_ATTRIBUTES
from DSA.SQL.dim.dim_DRGKontaktKlassifikation import DENORMALISED
from DSA.SQL.fct.fct_DRGKontakt import (
    FACT_COLUMNS,
    MERGE_SQL,
)
from DSA.SQL.staging.drg_kontakt_kolonner import (
    KLASSIFIKATION_ATTRIBUTES,
    PRE_COLUMNS,
    klassifikation_clean_code_sql,
)

pytestmark = pytest.mark.unit

_DDL_DIR = Path(__file__).resolve().parents[2] / "infrastructure" / "ddl" / "tables" / "drg"


def _ddl_columns(ddl_file: str, table: str) -> list[str]:
    """Column names of one CREATE TABLE block, in DDL order."""
    text = (_DDL_DIR / ddl_file).read_text()
    match = re.search(
        rf"CREATE TABLE \[\w+\]\.\[{table}\]\((.*?)\n    \) ON \[PRIMARY\]", text, re.S
    )
    assert match, f"CREATE TABLE {table} ikke fundet i {ddl_file}"
    return re.findall(r"^\s+\[(\w+)\]", match.group(1), re.M)


# ---------------------------------------------------------------------------
# clean_codes
# ---------------------------------------------------------------------------


def test_klassifikation_clean_code_er_laengde_praefikset():
    """Uden laengde-praefiks ville ('AB','C') og ('A','BC') hashe ens —
    sammenkaedningen skal vaere injektiv."""
    sql = klassifikation_clean_code_sql("d")
    assert sql.count("CONCAT(LEN(") == 2 + len(KLASSIFIKATION_ATTRIBUTES)


# ---------------------------------------------------------------------------
# DDL holdes til mappingen
# ---------------------------------------------------------------------------


def test_dim_drgkontakt_ddl_matcher_mappingen():
    ddl = _ddl_columns("03_dims.sql", "DRGKontakt")
    forventet = [
        "dw_ek_DRGKontakt",
        "clean_code_DRGKontakt",
        *EGENSKABER_ATTRIBUTES,
        "dw_timestamp_insert",
        "dw_timestamp_update",
    ]
    assert ddl == forventet


def test_dim_klassifikation_ddl_matcher_attributsaettet():
    ddl = _ddl_columns("03_dims.sql", "DRGKontaktKlassifikation")
    forventet = [
        "dw_ek_DRGKontaktKlassifikation",
        "clean_code_DRGKontaktKlassifikation",
        *KLASS_DIM_ATTRIBUTES,
        *DENORMALISED,
        "dw_timestamp_insert",
        "dw_timestamp_update",
    ]
    assert ddl == forventet


def test_fct_ddl_matcher_fact_kolonnerne():
    ddl = _ddl_columns("04_facts.sql", "DRGKontakt")
    forventet = [
        "dw_ek_DRGKontakt",
        *FACT_COLUMNS,
        "dw_timestamp_insert",
        "dw_timestamp_update",
        *BORGER_KEYS_COLUMNS,
    ]
    assert ddl == forventet


def test_ddl_typer_matcher_mappingens_attributtyper():
    text = (_DDL_DIR / "03_dims.sql").read_text()
    types = {c.name: c.sql_type for c in PRE_COLUMNS}
    for navn in EGENSKABER_ATTRIBUTES:
        if navn in ("leverancetype", "takstsystem"):
            continue
        assert re.search(
            rf"\[{navn}\] {re.escape(types[navn])} NULL", text
        ), f"{navn}: DDL-typen matcher ikke mappingens {types[navn]}"


# ---------------------------------------------------------------------------
# map er append-only
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# dims: Type 1 med NULL-sikker change detection
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# fct: resolve, grain, kontroltotal, diagnostik
# ---------------------------------------------------------------------------


def test_fct_merge_except_daekker_alle_kolonner_undtagen_gruppe_fk():
    from DSA.SQL.fct.fct_DRGKontakt import GROUP_FK_COLUMNS

    matched = MERGE_SQL.split("WHEN NOT MATCHED")[0]
    for col in FACT_COLUMNS:
        if col in GROUP_FK_COLUMNS:
            # group FKs are owned by the per-type refresh, not the MERGE, so a
            # cross-type delta never clobbers the other type's key to -1
            assert f"src.[{col}]" not in matched and f"tgt.[{col}]" not in matched
        else:
            assert f"src.[{col}]" in matched and f"tgt.[{col}]" in matched
    # the borger keys are set on INSERT and owned by borger_keys_fct_DRGKontakt afterwards
    for col in BORGER_KEYS_COLUMNS:
        assert f"[{col}]" not in matched


# ---------------------------------------------------------------------------
# registrering og DQA
# ---------------------------------------------------------------------------


def test_dqa_subject_genererer_checks_fra_lineage():
    from dqa.config.dwh_subjects import DWH_SUBJECTS

    subject = next(s for s in DWH_SUBJECTS if s.table == "fct.DRGKontakt")
    check_types = {c.check_type for c in subject.checks}
    assert "sentinel_rate" in check_types
    assert "referential_integrity" in check_types
    assert subject.identity_column == "dw_ek_DRGKontakt"
