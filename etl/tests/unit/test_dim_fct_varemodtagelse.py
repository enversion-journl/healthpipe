# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the dim.Varemodtagelse / fct.Varemodtagelse chain (ILS dbo.ordvlev).

Pre-staging reads the archive only and never stages the supplier number. The
chain's contract is its column set: staging, the MERGEs and the DDL must name the
same columns. The lineage YAML is held to the DDL by lineage_ddl_check.
"""

import sys

import DSA.SQL.dim.dim_Varemodtagelse  # noqa: F401
import DSA.SQL.fct.fct_Varemodtagelse  # noqa: F401
import DSA.SQL.staging.pre_stg_Varemodtagelse_ils  # noqa: F401
import DSA.SQL.staging.stg_dim_Varemodtagelse_ils  # noqa: F401
import DSA.SQL.staging.stg_fct_Varemodtagelse_ils  # noqa: F401
import pytest
from DSA.SQL.staging.stg_dim_ILSBruger import sql_join_ilsbruger_initialrolle
from DSI.mssql.archive.ils_archive_configs import ils_dfm_archive_configs
from tests.utils.column_contract_helpers import ddl_columns, selected_aliases

pytestmark = [pytest.mark.unit, pytest.mark.erp]

_pre = sys.modules["DSA.SQL.staging.pre_stg_Varemodtagelse_ils"]
_stg_dim = sys.modules["DSA.SQL.staging.stg_dim_Varemodtagelse_ils"]
_dim = sys.modules["DSA.SQL.dim.dim_Varemodtagelse"]
_stg_fct = sys.modules["DSA.SQL.staging.stg_fct_Varemodtagelse_ils"]
_fct = sys.modules["DSA.SQL.fct.fct_Varemodtagelse"]

_PRE_TABLE = "[stg].[pre_Varemodtagelse_ils]"


class TestPreStaging:
    def test_delta_binds_receipt_order_header_and_order_line_changes(self):
        # One checkpoint each for changed receipts, order headers and order lines.
        assert _pre.build_sql(delta=True).count("?") == 3
        assert "?" not in _pre.build_sql(delta=False)

    def test_staged_columns_are_archived_and_exclude_the_supplier_number(self):
        cfg = next(c for c in ils_dfm_archive_configs if c.target_table == "ils_ordvlev")
        archived = {"prrowid", *cfg.non_key_columns, "dw_timestamp_update"}
        staged = selected_aliases(_pre.build_sql(False), _PRE_TABLE)
        raw = [c for c in staged if not c.startswith(("clean_code_", "bk_"))]
        assert raw and set(raw) <= archived
        assert "lnr" not in staged


# Per layer: staging SQL and its table, the MERGE source and its temp table, the
# columns the MERGE writes, how a staged column is named, and the DDL file.
# The fact layer turns each staged CleanCode into its key.
_FCT_LOOKUPS = {
    "dw_ek_Lager": "clean_code_Lager",
    "dw_ek_Ordre": "clean_code_Ordre",
    "dw_ek_Ordrelinje": "clean_code_Ordrelinje",
    "dw_ek_ILSLeverandoer": "clean_code_ILSLeverandoer",
    "dw_ek_ILSVare": "clean_code_ILSVare",
    "dw_ek_Leverandoervare": "clean_code_Leverandoervare",
    "dw_ek_ILSBruger_ajourfoert_af": "clean_code_ILSBruger_ajourfoert_af",
}

_LAYERS = {
    "dim": {
        "staging": (_stg_dim.BUILD_SQL, "[stg].[dim_Varemodtagelse_ils]"),
        "resolve": (_dim.RESOLVE_SQL, "#Varemodtagelse_Resolved"),
        "columns": _dim.ATTRIBUTE_COLUMNS,
        "staged": list(_dim.ATTRIBUTE_COLUMNS),
        "ddl": ("02_dims.sql", "dim"),
    },
    "fct": {
        "staging": (_stg_fct.BUILD_SQL, "[stg].[fct_Varemodtagelse_ils]"),
        "resolve": (_fct.RESOLVE_SQL, "#Varemodtagelse_Facts"),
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
        assert selected_aliases(*spec["resolve"]) == ["dw_ek_Varemodtagelse", *spec["columns"]]

    def test_merge_reads_staging_and_maps_only(self, layer):
        resolve_sql = _LAYERS[layer]["resolve"][0]
        assert "[dim]." not in resolve_sql
        assert "[fct]." not in resolve_sql

    def test_ddl_names_the_merged_columns(self, layer):
        spec = _LAYERS[layer]
        file, schema = spec["ddl"]
        assert ddl_columns(file, schema, "Varemodtagelse") == [
            "dw_ek_Varemodtagelse",
            *spec["columns"],
            "dw_timestamp_insert",
            "dw_timestamp_update",
        ]


class TestFactStaging:
    def test_ajourfoert_af_looks_up_initials_then_bruger_id(self):
        assert sql_join_ilsbruger_initialrolle("p.ajourfoerer", "ajourfoert") in _stg_fct.BUILD_SQL
