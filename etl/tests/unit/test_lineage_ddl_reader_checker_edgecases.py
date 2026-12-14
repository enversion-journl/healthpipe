# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

from __future__ import annotations

import textwrap

import pytest
from data_lineage.tools.lineage_ddl_check.checker import ColumnFinding, check
from data_lineage.tools.lineage_ddl_check.ddl_parser import DdlTable
from data_lineage.tools.lineage_ddl_check.lineage_reader import LineageTable, read_lineage

pytestmark = pytest.mark.unit

# ---------------------------------------------------------------------------
# Adversarial edge cases for lineage_reader.read_lineage and checker.check.
#
# All cases assert the verifier's real (correct, by-design) behaviour. Two
# behaviours are explicitly LIMITATIONS rather than bugs and are documented as
# such inline:
#   * duplicate YAML column keys collapse silently (a YAML mapping property),
#   * an explicit empty `Columns: {}` is accepted (but the checker then flags
#     every DDL column, so the gate still fails — just via a different category).
# ---------------------------------------------------------------------------

SCHEMAS = ("dim", "fct", "fhir")


def _write(tmp_path, schema, filename, text, *, dedent=True, encoding="utf-8"):
    d = tmp_path / schema
    d.mkdir(parents=True, exist_ok=True)
    body = textwrap.dedent(text) if dedent else text
    (d / filename).write_text(body, encoding=encoding)


def _ddl(name, cols):
    return DdlTable(name=name, columns=tuple(cols), source_file="x.sql")


def _lin(name, cols):
    return LineageTable(name=name, columns=tuple(cols), source_file="x.yml")


# --------------------------------------------------------------------------- #
# reader edge cases
# --------------------------------------------------------------------------- #


def test_columns_empty_mapping_still_fails_gate_via_checker(tmp_path):
    # The empty-Columns:{} limitation is not swallowed end-to-end: the checker
    # reports every DDL column under columns_ddl_not_lineage, so the gate fails.
    _write(tmp_path, "dim", "e.yml", "dso_lineage:\n  TableName: dim.E\n  Columns: {}\n")
    lineage, malformed = read_lineage(tmp_path, SCHEMAS)
    report = check({"dim.E": _ddl("dim.E", ["K", "V"])}, lineage, malformed=malformed)
    assert report.columns_ddl_not_lineage == [
        ColumnFinding("dim.E", "K"),
        ColumnFinding("dim.E", "V"),
    ]
    assert report.has_findings


def test_two_files_same_tablename_is_malformed_duplicate(tmp_path):
    _write(
        tmp_path,
        "dim",
        "a_first.yml",
        """
        dso_lineage:
          TableName: dim.Twin
          Columns:
            A: {}
        """,
    )
    _write(
        tmp_path,
        "dim",
        "b_second.yml",
        """
        dso_lineage:
          TableName: dim.Twin
          Columns:
            B: {}
        """,
    )
    tables, malformed = read_lineage(tmp_path, SCHEMAS)
    assert tables["dim.Twin"].columns == ("A",)  # first (sorted) wins
    assert any("duplicate" in m.lower() and "dim.Twin" in m for m in malformed)


# --------------------------------------------------------------------------- #
# checker edge cases
# --------------------------------------------------------------------------- #


def test_report_lists_are_sorted_and_deterministic():
    ddl = {
        "dim.C": _ddl("dim.C", ["K"]),
        "dim.B": _ddl("dim.B", ["K"]),
        "dim.A": _ddl("dim.A", ["Zeta", "Alpha", "Mu"]),
    }
    lineage = {
        "dim.A": _lin("dim.A", []),
        "dim.Z": _lin("dim.Z", ["K"]),
        "dim.Y": _lin("dim.Y", ["K"]),
    }
    report = check(ddl, lineage)
    assert report.tables_missing_lineage == ["dim.B", "dim.C"]
    assert [f.column for f in report.columns_ddl_not_lineage] == ["Alpha", "Mu", "Zeta"]
    assert report.lineage_missing_ddl == ["dim.Y", "dim.Z"]


def test_system_columns_apply_only_to_ddl_not_lineage_direction():
    # A system column present in lineage-but-not-DDL is STILL flagged.
    report = check(
        {"dim.A": _ddl("dim.A", ["K"])},
        {"dim.A": _lin("dim.A", ["K", "dw_timestamp_insert"])},
        system_columns=frozenset({"dw_timestamp_insert"}),
    )
    assert report.columns_ddl_not_lineage == []
    assert report.columns_lineage_not_ddl == [ColumnFinding("dim.A", "dw_timestamp_insert")]
    assert report.has_findings


def test_ignored_tables_apply_only_to_tables_missing_lineage():
    # An ignored table that DOES have lineage still has its columns compared.
    report = check(
        {"fhir.Store": _ddl("fhir.Store", ["K", "Extra"])},
        {"fhir.Store": _lin("fhir.Store", ["K"])},
        ignored_tables=frozenset({"fhir.Store"}),
    )
    assert report.tables_missing_lineage == []
    assert report.columns_ddl_not_lineage == [ColumnFinding("fhir.Store", "Extra")]
    assert report.has_findings


def test_ignored_tables_does_not_suppress_lineage_missing_ddl():
    report = check(
        {},
        {"fhir.Store": _lin("fhir.Store", ["K"])},
        ignored_tables=frozenset({"fhir.Store"}),
    )
    assert report.lineage_missing_ddl == ["fhir.Store"]
    assert report.has_findings
