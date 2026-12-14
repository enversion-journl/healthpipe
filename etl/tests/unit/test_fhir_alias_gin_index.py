# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The index asset: the GIN alias index for Patient, and which indexes a run counts as created."""

import re
from unittest.mock import MagicMock

import dagster as dg
import pytest
from utils.fhir.index_config import IDENTIFIER_ALIAS_GIN_RESOURCES, alias_gin_index_name

pytestmark = pytest.mark.unit


def test_patient_has_an_alias_index_and_the_name_does_not_hit_phase_0():
    assert "Patient" in IDENTIFIER_ALIAS_GIN_RESOURCES
    navn = alias_gin_index_name("patient")
    assert navn == "idx_patient_identifier_alias" and not navn.endswith("_opt") and len(navn) <= 63


def test_the_index_asset_creates_the_gin_index_concurrently_and_analyzes_the_table(monkeypatch):
    from infrastructure.assets import fhir_ifdb_infrastructure as modul

    cur = MagicMock()
    cur.fetchone.return_value = (None, None)  # to_regclass empty; the alias index does not exist
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cur
    db = MagicMock()
    db.get_connection.return_value.__enter__.return_value = conn
    monkeypatch.setattr(modul, "check_sof_required_indexes", lambda *a, **k: [])

    result = modul.fhir_ifdb_database_indexes(context=dg.build_asset_context(), fhir_database=db)
    statements = [str(c.args[0]) for c in cur.execute.call_args_list]
    gin = [s for s in statements if "USING gin" in s and " ON patient " in s]
    # Only the values are indexed; jsonb_path_ops makes the lookup one probe, and
    # fastupdate=off removes the pending list.
    assert gin == [
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_patient_identifier_alias "
        "ON patient USING gin ((jsonb_path_query_array(resource->'identifier', "
        "'$[*].value')) jsonb_path_ops) WITH (fastupdate = off)"
    ]
    assert "ANALYZE patient" in statements
    assert "Patient:identifier_alias" in result.metadata["index_specs"].value


KONFIGURERET = ("expr", ["jsonb_path_ops"], ["fastupdate=off"])


def _koer_mod_katalog(monkeypatch, katalog):
    """Run the asset against a catalog of index name to definition facts.

    Names are cut to 63 characters, as Postgres does, and carry the schema only outside the
    default one. CREATE adds an index with the configured facts and DROP removes it, so a
    second run sees what the first built and what the cleanups dropped. The far schema is present.
    """
    from infrastructure.assets import fhir_ifdb_infrastructure as modul

    cur = MagicMock()
    sidste: dict = {}

    def noegle(navn):
        skema, _, navn = navn.rpartition(".")
        return f"{skema}.{navn[:63]}" if skema else navn[:63]

    def execute(sql, params=None):
        sidste["sql"], sidste["params"] = sql, params
        if oprettet := re.match(r"CREATE .*INDEX .*IF NOT EXISTS (\S+) ON (\S+)", sql):
            navn, tabel = oprettet.groups()
            skema = tabel.rpartition(".")[0]
            katalog.setdefault(noegle(f"{skema}.{navn}" if skema else navn), KONFIGURERET)
        elif droppet := re.match(r"DROP INDEX (?:CONCURRENTLY )?IF EXISTS (\S+)", sql):
            katalog.pop(noegle(droppet.group(1)), None)

    def fetchone():
        sql, params = sidste["sql"], sidste["params"]
        if sql.startswith("SELECT to_regclass(%s)"):
            return ("oid",) if noegle(params[0]) in katalog else (None,)
        if sql.startswith("SELECT to_regclass("):
            return ("oid",)
        if sql.startswith("SELECT 1 FROM pg_class WHERE relname = %s"):
            return (1,) if params[0] in katalog else None
        if sql.startswith("SELECT pg_get_expr"):
            return katalog.get(noegle(params[0]))
        return None

    cur.execute.side_effect = execute
    cur.fetchone.side_effect = fetchone
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cur
    db = MagicMock()
    db.get_connection.return_value.__enter__.return_value = conn
    monkeypatch.setattr(modul, "check_sof_required_indexes", lambda *a, **k: [])
    result = modul.fhir_ifdb_database_indexes(context=dg.build_asset_context(), fhir_database=db)
    return result.metadata, [str(c.args[0]) for c in cur.execute.call_args_list]


def _bygget(statements):
    return [
        s for s in statements if s.startswith("CREATE") and " INDEX " in s and "pg_temp" not in s
    ]


def test_only_built_indexes_count_as_created_and_a_second_run_builds_none(monkeypatch):
    katalog: dict = {}
    forste, statements_forste = _koer_mod_katalog(monkeypatch, katalog)
    anden, statements_anden = _koer_mod_katalog(monkeypatch, katalog)
    specs = forste["index_specs"].value
    assert specs, "the asset ensured no indexes"
    assert forste["indexes_created"].value == len(_bygget(statements_forste)) == len(specs)
    assert anden["indexes_created"].value == len(_bygget(statements_anden)) == 0
    assert anden["indexes_existing"].value == len(specs)


def _droppet(statements):
    return any(
        s.startswith("DROP INDEX CONCURRENTLY IF EXISTS idx_patient_identifier_alias")
        for s in statements
    )


@pytest.mark.parametrize(
    "eksisterende",
    [
        ("expr", ["jsonb_path_ops"], []),
        ("expr", ["jsonb_ops"], ["fastupdate=off"]),
        ("andet udtryk", ["jsonb_path_ops"], ["fastupdate=off"]),
    ],
    ids=["without-fastupdate", "other-class", "other-expression"],
)
def test_an_outdated_alias_index_is_rebuilt(monkeypatch, eksisterende):
    katalog = {"idx_patient_identifier_alias": eksisterende}
    _, statements = _koer_mod_katalog(monkeypatch, katalog)
    assert _droppet(statements) and katalog.get("idx_patient_identifier_alias") == KONFIGURERET


def test_a_current_alias_index_is_left_in_place(monkeypatch):
    """The rebuild takes minutes, and meanwhile the lookups scan the whole table."""
    _, statements = _koer_mod_katalog(monkeypatch, {"idx_patient_identifier_alias": KONFIGURERET})
    assert not _droppet(statements)
