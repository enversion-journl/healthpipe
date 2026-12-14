# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the dim.Ordre / fct.Ordre chain.

The chain's contract is its column set: staging, the MERGEs and the DDL must
name the same columns. The lineage YAML is held to the DDL by lineage_ddl_check.
"""

import re
import sys

import DSA.SQL.dim.dim_Ordre  # noqa: F401
import DSA.SQL.fct.fct_Ordre  # noqa: F401
import DSA.SQL.staging.pre_stg_Ordre_ils  # noqa: F401
import DSA.SQL.staging.stg_dim_Ordre_ils  # noqa: F401
import DSA.SQL.staging.stg_fct_Ordre_ils  # noqa: F401
import pytest
from DSA.SQL.common.cpr_form_sql import CPR_FORM_MARKER
from DSI.mssql.archive.ils_archive_configs import ils_dfm_archive_configs
from tests.utils.column_contract_helpers import ddl_columns, selected_aliases

pytestmark = [pytest.mark.unit, pytest.mark.erp]

_pre = sys.modules["DSA.SQL.staging.pre_stg_Ordre_ils"]
_stg_dim = sys.modules["DSA.SQL.staging.stg_dim_Ordre_ils"]
_stg_fct = sys.modules["DSA.SQL.staging.stg_fct_Ordre_ils"]
_dim = sys.modules["DSA.SQL.dim.dim_Ordre"]
_fct = sys.modules["DSA.SQL.fct.fct_Ordre"]


# Per layer: staging SQL and its table, the MERGE source and its temp table, the
# columns the MERGE writes, how a staged column is named, and the DDL file.
# The user and date roles sit on fct.Ordre; the fact layer turns each staged CleanCode into its key.
_FCT_LOOKUPS = {
    "dw_ek_Lager": "clean_code_Lager",
    "dw_ek_ILSLeverandoer": "clean_code_ILSLeverandoer",
    "dw_ek_ILSBruger_oprettet_af": "clean_code_ILSBruger_oprettet_af",
    "dw_ek_ILSBruger_ajourfoert_af": "clean_code_ILSBruger_ajourfoert_af",
}

_LAYERS = {
    "dim": {
        "staging": (_stg_dim.BUILD_SQL, "[stg].[dim_Ordre_ils]"),
        "resolve": (_dim.RESOLVE_SQL, "#Ordre_Resolved"),
        "columns": _dim.ATTRIBUTE_COLUMNS,
        "staged": list(_dim.ATTRIBUTE_COLUMNS),
        "ddl": ("02_dims.sql", "dim"),
    },
    "fct": {
        "staging": (_stg_fct.BUILD_SQL, "[stg].[fct_Ordre_ils]"),
        "resolve": (_fct.RESOLVE_SQL, "#Ordre_Facts"),
        "columns": _fct.FACT_COLUMNS,
        "staged": [_FCT_LOOKUPS.get(c, c) for c in _fct.FACT_COLUMNS],
        "ddl": ("03_facts.sql", "fct"),
    },
}


@pytest.mark.parametrize("layer", sorted(_LAYERS))
class TestColumnContract:
    def test_staging_feeds_every_merged_column(self, layer):
        spec = _LAYERS[layer]
        assert selected_aliases(*spec["staging"]) == spec["staged"]
        assert selected_aliases(*spec["resolve"]) == ["dw_ek_Ordre", *spec["columns"]]

    def test_merge_reads_staging_and_maps_only(self, layer):
        resolve_sql = _LAYERS[layer]["resolve"][0]
        assert "[dim]." not in resolve_sql
        assert "[fct]." not in resolve_sql

    def test_ddl_names_the_merged_columns(self, layer):
        spec = _LAYERS[layer]
        file, schema = spec["ddl"]
        assert ddl_columns(file, schema, "Ordre") == [
            "dw_ek_Ordre",
            *spec["columns"],
            "dw_timestamp_insert",
            "dw_timestamp_update",
        ]


class TestPreStaging:
    def test_reads_the_archive_not_ext(self):
        for delta in (False, True):
            sql = _pre.build_sql(delta)
            assert "[arc].[ils_ordh]" in sql
            assert "[ext]." not in sql

    def test_delta_binds_the_checkpoint_once_and_full_load_not_at_all(self):
        assert _pre.build_sql(delta=True).count("?") == 1
        assert "?" not in _pre.build_sql(delta=False)

    def test_staged_archive_columns_are_archived(self):
        cfg = next(c for c in ils_dfm_archive_configs if c.target_table == "ils_ordh")
        archived = {"prrowid", *cfg.non_key_columns, "dw_timestamp_update"}
        select = _pre.build_sql(False).split("INTO [stg].[pre_Ordre_ils]")[0].rsplit("SELECT", 1)[1]
        # The bare column lines; the CleanCode CASE expressions span several lines.
        bare = re.findall(r"^\s+(\w+),?$", select, re.M)
        raw = [c for c in bare if c != "CASE" and not c.startswith("clean_code_")]
        assert raw and set(raw) <= archived

    def test_home_patient_address_is_not_staged(self):
        sql = _pre.build_sql(False)
        for column in ("adr1", "adr2", "adr3", "adr4", "adr5"):
            assert column not in sql


class TestCprFormMasking:
    def test_creator_is_masked_in_staging(self):
        assert CPR_FORM_MARKER in _stg_fct.BUILD_SQL
