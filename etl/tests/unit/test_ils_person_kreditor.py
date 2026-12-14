# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Every chain builds clean_code_Kreditor with the shared helper, and ILS
giro = 'Person' rows never yield one.

The same tax id must give the same map.Kreditor key whichever system it comes
from, so no chain spells the 'CVR_' formula itself; these tests fail when one
does. For Person suppliers (home patients, employees with expenses) lev.se_nr
holds a birth date or CPR number, not a CVR. Every ILS chain that derives a
clean_code_Kreditor from se_nr must go through the guarded
``sql_ils_kreditor_cleancode``, so a person cannot become, or link to, a
dim.Kreditor member.
"""

import re
from pathlib import Path

import pytest
from DSA.SQL.dim.dim_Kreditor import _build_resolve_sql
from DSA.SQL.staging.stg_dim_ILSLeverandoer import STG_SQL as ILSLEVERANDOER_STG_SQL
from DSA.SQL.staging.stg_dim_Kreditor import _build_stg_sql
from DSA.SQL.staging.stg_fct_AftaleVarePris_ils import _build_staging_sql
from utils.sql.leverandoervare_ilsvare_sql import sql_lev_current_cte
from utils.sql.tax_id_sql import sql_cvr_cleancode_from_column, sql_ils_kreditor_cleancode

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]

BARE = sql_cvr_cleancode_from_column("lev.se_nr")
GUARDED = sql_ils_kreditor_cleancode("lev.se_nr")
PERSON_GUARD = "CASE WHEN lev.giro = 'Person' THEN NULL ELSE"


def test_guarded_clean_code_is_null_for_person_rows():
    assert GUARDED.startswith(PERSON_GUARD)
    assert BARE in GUARDED


@pytest.mark.parametrize(
    "sql",
    [
        pytest.param(_build_stg_sql(None), id="stg_dim_Kreditor-full"),
        pytest.param(_build_stg_sql("2026-10-27 03:00:00"), id="stg_dim_Kreditor-delta"),
        pytest.param(_build_resolve_sql(None), id="dim_Kreditor-ils_pick"),
        pytest.param(sql_lev_current_cte(), id="lev_current"),
        pytest.param(_build_staging_sql(""), id="stg_fct_AftaleVarePris_ils"),
        pytest.param(ILSLEVERANDOER_STG_SQL, id="stg_dim_ILSLeverandoer"),
    ],
)
def test_every_se_nr_clean_code_is_person_guarded(sql):
    # GUARDED contains BARE, so equal counts mean no bare occurrence is left.
    assert sql.count(BARE) >= 1
    assert sql.count(BARE) == sql.count(GUARDED)


TAX_ID_HELPER = "utils/sql/tax_id_sql.py"
# The CVR key prefix as a SQL literal (with + or CONCAT); only the shared helper may spell it.
_HAND_BUILT_CVR_KEY = re.compile(r"'CVR_'")
# The bare helper called on an ILS lev column that can hold a person's number.
_BARE_HELPER_ON_ILS_COLUMN = re.compile(
    r"sql_cvr_cleancode_from_column\(\s*f?[\"'][^\"']*\b(se_nr|cvr_nr)\b"
)
# Call sites that wrap the bare helper in sql_unless_ils_person themselves.
_BARE_HELPER_ALLOWED = {"DSA/SQL/staging/stg_dim_ILSLeverandoer.py"}


def _python_sources():
    for top in ("DSA", "utils"):
        yield from (ROOT / top).rglob("*.py")


def test_no_chain_hand_builds_a_cvr_clean_code():
    helper_source = (ROOT / TAX_ID_HELPER).read_text(encoding="utf-8")
    assert _HAND_BUILT_CVR_KEY.search(helper_source), "pattern misses the helper; scan is broken"
    offenders = [
        str(p.relative_to(ROOT))
        for p in _python_sources()
        if _HAND_BUILT_CVR_KEY.search(p.read_text(encoding="utf-8"))
        and str(p.relative_to(ROOT)) != TAX_ID_HELPER
    ]
    assert offenders == [], f"use sql_cvr_cleancode_from_column instead: {offenders}"


def test_bare_helper_is_only_used_on_ils_columns_where_guarded():
    callers = [
        str(p.relative_to(ROOT))
        for p in _python_sources()
        if _BARE_HELPER_ON_ILS_COLUMN.search(p.read_text(encoding="utf-8"))
    ]
    assert callers, "no call on an ILS column found; scan is broken"
    offenders = [c for c in callers if c not in _BARE_HELPER_ALLOWED]
    assert offenders == [], f"use sql_ils_kreditor_cleancode instead: {offenders}"
