# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for ref_kmd_fakturalinje_unspsc_match asset."""

import sys
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import DSA.SQL.ref.kmd_fakturalinje_unspsc_match  # noqa: F401
import pytest
from core.dfm_config import RunModeConfig
from dagster import build_asset_context
from DSA.SQL.common.unspsc_match_shared import MATCH_CURRENCY_SCALE, sql_match_currency
from DSA.SQL.ref.kmd_fakturalinje_unspsc_match import build_match_rows_cte, build_ref_merge_sql

pytestmark = pytest.mark.unit

_module = sys.modules["DSA.SQL.ref.kmd_fakturalinje_unspsc_match"]
ref_kmd_fakturalinje_unspsc_match_asset = _module.ref_kmd_fakturalinje_unspsc_match


class TestRefKmdFakturalinjeUnspscMatchSql:

    def test_depends_on_kmd_arc_only(self):
        dep_keys = {str(dep) for dep in ref_kmd_fakturalinje_unspsc_match_asset.dependency_keys}
        assert any("arc_kmd_uddata_spend_analysis_lines" in dep for dep in dep_keys)
        assert any("arc_kmd_uddata_invoice" in dep for dep in dep_keys)
        assert any("arc_kmd_uddata_unspsc" in dep for dep in dep_keys)
        assert not any("mysupply" in dep.lower() for dep in dep_keys)

    def test_dedupes_duplicate_sal_line_items_before_aggregate(self):
        match_sql = build_match_rows_cte()
        assert "KmdDeduped" in match_sql
        assert "DW_SK_SpendAnalysisLineItem" in match_sql
        assert "DW_EK_SpendAnalysisLine DESC" in match_sql
        assert "dedup_rn = 1" in match_sql
        assert "FROM KmdDeduped" in match_sql

    def test_aggregates_on_invoice_line_sk(self):
        match_sql = build_match_rows_cte()
        assert "KmdAggregated" in match_sql
        assert "GROUP BY\n        DW_SK_Invoice,\n        DW_SK_InvoiceLine" in match_sql
        assert f"ROUND(SUM(LineAmount), {MATCH_CURRENCY_SCALE})" in match_sql
        assert f"ROUND(MAX(unit_price), {MATCH_CURRENCY_SCALE})" in match_sql
        assert "SUM(invoiced_quantity)" in match_sql

    def test_rounds_invoice_total_at_build(self):
        match_sql = build_match_rows_cte()
        assert sql_match_currency("inv.[LineExtensionTotalAmount]") in match_sql

    def test_delta_scope_uses_affected_kmd_invoices(self):
        merge_sql = build_ref_merge_sql(full_scope=False, checkpoint_param="2024-01-01")
        assert "AffectedInvoices" in merge_sql
        assert "dw_timestamp_update] > '2024-01-01'" in merge_sql
        assert "[arc].[mysupply_statistic_invoice_header]" not in merge_sql

    def test_full_scope_reads_all_kmd_match_rows(self):
        merge_sql = build_ref_merge_sql(full_scope=True, checkpoint_param="1900-01-01")
        assert "FROM MatchRows" in merge_sql
        assert "[arc].[mysupply_statistic_invoice_header]" not in merge_sql

    def test_soft_delete_on_merge(self):
        merge_sql = build_ref_merge_sql(full_scope=True, checkpoint_param="1900-01-01")
        assert "dw_is_deleted] = 1" in merge_sql


class _DeferredErrorCursor:
    """Reports an error in the MERGE batch only on nextset(), as mssql-python does."""

    rowcount = 0

    def __init__(self):
        self._merge_batch = False

    def execute(self, sql, *params):
        self._merge_batch = "MERGE [ref].[KMDFakturalinjeUNSPSCMatch]" in sql

    def nextset(self):
        if self._merge_batch:
            raise RuntimeError("Invalid object name 'AffectedInvoices'.")
        return False

    def fetchone(self):
        return (0,)

    def close(self):
        pass


class _Resource:
    def __init__(self, conn):
        self._conn = conn

    @contextmanager
    def get_connection(self):
        yield self._conn


class TestRefKmdFakturalinjeUnspscMatchRun:
    def test_error_in_a_later_statement_fails_the_run_and_keeps_the_checkpoint(self, monkeypatch):
        dfm = MagicMock()
        dfm.start_dfm_run.return_value = SimpleNamespace(log_id=1, checkpoint="1900-01-01 00:00:00")
        monkeypatch.setattr(_module, "DfmManager", lambda *args, **kwargs: dfm)
        conn = MagicMock()
        conn.cursor.return_value = _DeferredErrorCursor()
        run = ref_kmd_fakturalinje_unspsc_match_asset.op.compute_fn.decorated_fn

        with pytest.raises(RuntimeError, match="AffectedInvoices"):
            run(build_asset_context(), _Resource(conn), RunModeConfig(mode="delta"))

        conn.commit.assert_not_called()
        dfm.set_checkpoint.assert_not_called()
