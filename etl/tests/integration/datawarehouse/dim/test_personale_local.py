# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The dim.Personale chain on an isolated LOCAL SQL Server, using synthetic rows only.

Opt in with ENABLE_TEST_WRITES=true, PERSONALE_TEST_PASSWORD and optionally
PERSONALE_TEST_PORT (default 15452). The host is fixed to loopback. The test creates
and drops its own randomly named database, loads the real base DDL for the tables
the chain reads and writes, and materializes stg_dim_Personale, map_Personale,
bridge_PersonaleKonto and dim_Personale three times.

Every CPR number below is synthetic.
"""

import os
from pathlib import Path
from uuid import uuid4

import dagster as dg
import pytest
from core.resources import MSSQLResource
from DSA.FHIR.Practitioner.practitioner_common import SOURCE_TABLE_CODE as SILKEBORGDATA
from DSA.FHIR.Practitioner.Practitioner_EPJI_dfm import SOURCE_TABLE_CODE as EPJ
from DSA.SQL.bridge.bridge_PersonaleKonto import bridge_PersonaleKonto
from DSA.SQL.dim.dim_Personale import dim_Personale
from DSA.SQL.map.map_Personale import map_Personale
from DSA.SQL.staging.stg_dim_Personale import stg_dim_Personale
from infrastructure.utils.ddl_loader import split_sql_batches
from utils.fhir.identifier_systems import SYSTEM_EPJI_CPR, SYSTEM_REGION_REGIONSID

DDL = Path(__file__).resolve().parents[4] / "infrastructure" / "ddl"
pytestmark = pytest.mark.integration

CPR_GROUP_ONE = "0101010001"
CPR_GROUP_ONE_SECOND = "0101010005"
CPR_OWN = "0101010009"
CPR_TWO_GROUPS = "0101010002"
CPR_SUPERSEDED = "0101010003"
CPR_SHARED = "0101010004"
CPR_UNKNOWN_FORMAT = "010101000"
CHAIN = [stg_dim_Personale, map_Personale, bridge_PersonaleKonto, dim_Personale]


def _batches(relative: str, containing: str | None = None) -> list[str]:
    batches = split_sql_batches((DDL / relative).read_text(encoding="utf-8"))
    if containing is not None:
        batches = [b for b in batches if containing in b]
        assert batches, f"no batch in {relative} mentions {containing}"
    return batches


@pytest.fixture
def staging():
    password = os.getenv("PERSONALE_TEST_PASSWORD")
    if not password or os.getenv("ENABLE_TEST_WRITES", "").lower() != "true":
        pytest.skip("Requires an isolated local SQL Server and ENABLE_TEST_WRITES=true")
    port = int(os.getenv("PERSONALE_TEST_PORT", "15452"))
    name = "personale_staging_test_" + uuid4().hex
    admin = MSSQLResource(
        host="127.0.0.1", port=port, database="master", user="sa", password=password
    )
    with admin.get_connection() as conn:
        conn.autocommit = True
        conn.cursor().execute(f"CREATE DATABASE [{name}]")
    resource = MSSQLResource(
        host="127.0.0.1", port=port, database=name, user="sa", password=password
    )
    try:
        with resource.get_connection() as conn:
            cursor = conn.cursor()
            batches = [
                *_batches("common/00_schemas.sql"),
                *_batches("tables/meta/02_dfm_state.sql"),
                *_batches("tables/meta/03_dfm_run_log.sql"),
                *_batches("sources/epji/epji_practitioner.sql"),
                *_batches("sources/epji/epji_practitioner_identifier.sql"),
                *_batches("tables/fhir/01_tables.sql", "CREATE TABLE [fhir].[Practitioner] ("),
                *_batches("tables/shared_dimensions/01_maps.sql", "[map].[Personale]"),
                *_batches("tables/shared_dimensions/02_dims.sql", "[dim].[Personale]"),
                *_batches("tables/shared_dimensions/06_bridges.sql"),
            ]
            for batch in batches:
                cursor.execute(batch)
            conn.commit()
            cursor.close()
        yield resource
    finally:
        with admin.get_connection() as conn:
            conn.autocommit = True
            cursor = conn.cursor()
            cursor.execute(f"ALTER DATABASE [{name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
            cursor.execute(f"DROP DATABASE [{name}]")


def _execute(resource: MSSQLResource, sql: str, params: tuple = ()) -> None:
    with resource.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(sql, params)
        conn.commit()
        cursor.close()


def _rows(resource: MSSQLResource, sql: str) -> list[tuple]:
    with resource.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(sql)
        rows = [tuple(r) for r in cursor.fetchall()]
        cursor.close()
    return rows


def _account(resource, practitioner_id, code, regionsid, cpr, active=True):
    """One live EPJ account: archive rows plus its fhir.Practitioner row."""
    pk = practitioner_id.upper()
    _execute(
        resource,
        "INSERT INTO arc.epji_practitioner (PK, EXTERNAL_ID, STATE, NAME, dw_is_deleted, "
        "dw_timestamp_insert, dw_timestamp_update) VALUES (?, ?, ?, ?, 0, SYSUTCDATETIME(), "
        "SYSUTCDATETIME())",
        (pk, code, "1" if active else "0", f"Navn {practitioner_id}"),
    )
    if cpr is not None:
        _execute(
            resource,
            "INSERT INTO arc.epji_practitioner_identifier (PK, PRACTITIONER_PK, SYSTEM, VALUE, "
            "dw_is_deleted, dw_timestamp_insert, dw_timestamp_update) VALUES (?, ?, ?, ?, 0, "
            "SYSUTCDATETIME(), SYSUTCDATETIME())",
            (f"{pk}-cpr", pk, SYSTEM_EPJI_CPR, cpr),
        )
    if regionsid is not None:
        _execute(
            resource,
            "INSERT INTO arc.epji_practitioner_identifier (PK, PRACTITIONER_PK, SYSTEM, VALUE, "
            "dw_is_deleted, dw_timestamp_insert, dw_timestamp_update) VALUES (?, ?, ?, ?, 0, "
            "SYSUTCDATETIME(), SYSUTCDATETIME())",
            (f"{pk}-rid", pk, SYSTEM_REGION_REGIONSID, regionsid),
        )
    _execute(
        resource,
        "INSERT INTO fhir.Practitioner (practitioner_id, identifier_staff, identifier_regionsid, "
        "name_text, active, source_table, dw_is_deleted) VALUES (?, ?, ?, ?, ?, ?, 0)",
        (practitioner_id, code, regionsid, f"Navn {practitioner_id}", int(active), EPJ),
    )


def _silkeborgdata_person(resource, practitioner_id, cpr, cpr_previous=None, superseded=False):
    """A superseded row is stored the way the transform writes it: inactive and deleted."""
    _execute(
        resource,
        "INSERT INTO fhir.Practitioner (practitioner_id, identifier_cpr, identifier_cpr_previous, "
        "name_text, active, source_table, dw_is_deleted) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            practitioner_id,
            cpr,
            cpr_previous,
            f"Efternavn,{practitioner_id}",
            int(not superseded),
            SILKEBORGDATA,
            int(superseded),
        ),
    )


def _materialize(resource: MSSQLResource) -> dict:
    result = dg.materialize(
        CHAIN,
        resources={"mssql_target_staging": resource},
        instance=dg.DagsterInstance.ephemeral(),
    )
    assert result.success
    (staging_event,) = result.asset_materializations_for_node(stg_dim_Personale.op.name)
    return {key: value.value for key, value in staging_event.metadata.items()}


def _person_of(resource) -> dict[str, tuple[int, str]]:
    return {
        row[0]: (row[1], row[2])
        for row in _rows(
            resource,
            "SELECT bk_practitioner_id, dw_ek_Personale, clean_code_Personale "
            "FROM bridge.PersonaleKonto",
        )
    }


WRITTEN_TABLES = ("map.Personale", "bridge.PersonaleKonto", "dim.Personale")
OLD_STAMP = "2000-01-01"


def _backdate_stamps(resource) -> None:
    for table in WRITTEN_TABLES:
        _execute(resource, f"UPDATE {table} SET dw_timestamp_update = ?", (OLD_STAMP,))


def _restamped(resource) -> list[tuple]:
    return _rows(
        resource,
        " UNION ALL ".join(
            f"SELECT '{table}', COUNT(*) FROM {table} WHERE dw_timestamp_update <> '{OLD_STAMP}'"
            for table in WRITTEN_TABLES
        ),
    )


def test_personale_chain_groups_rows_into_persons(staging):
    # A case pair sharing a RegionsId that differs only in case and padding.
    _account(staging, "pr-a1", "pr-aaa1aa", "rg1", CPR_GROUP_ONE)
    _account(staging, "pr-a2", "PR-AAA1AA", " RG1 ", CPR_GROUP_ONE_SECOND, active=False)
    # No RegionsId; its CPR, in the deleted-account form, is held by group RG1 only.
    _account(staging, "pr-b1", "pr-bbb1bb", None, "slettet" + CPR_GROUP_ONE, active=False)
    # No RegionsId; joins RG1 by CPR, and is deleted before the third run.
    _account(staging, "pr-g1", "pr-ggg1gg", None, CPR_GROUP_ONE_SECOND)
    # No RegionsId, and its CPR is held by no group.
    _account(staging, "pr-c1", "pr-ccc1cc", None, CPR_OWN)
    # One CPR in two groups; only RG3, the larger RegionsId, has an active account.
    _account(staging, "pr-d1", "pr-ddd1dd", "RG2", CPR_TWO_GROUPS, active=False)
    _account(staging, "pr-e1", "pr-eee1ee", "RG3", CPR_TWO_GROUPS)
    _silkeborgdata_person(staging, "sd-s1", CPR_TWO_GROUPS)
    # A CPR correction: the live row joins RG1, the superseded row follows it.
    _silkeborgdata_person(staging, "sd-n1", CPR_GROUP_ONE, cpr_previous=CPR_SUPERSEDED)
    _silkeborgdata_person(staging, "sd-o1", CPR_SUPERSEDED, superseded=True)
    # Two accounts without a RegionsId share a CPR with group RG6; neither joins it.
    _account(staging, "pr-i1", "pr-iii1ii", "RG6", CPR_SHARED)
    _account(staging, "pr-j1", "pr-jjj1jj", None, CPR_SHARED)
    _account(staging, "pr-k1", "pr-kkk1kk", None, CPR_SHARED)
    # A lone account that later changes RegionsId.
    _account(staging, "pr-f1", "pr-fff1ff", "RG4", None)
    # Unknown CPR format; only the active account counts towards the warning.
    _account(staging, "pr-u1", "pr-uuu1uu", None, CPR_UNKNOWN_FORMAT)
    _account(staging, "pr-u2", "pr-uuu2uu", None, CPR_UNKNOWN_FORMAT, active=False)
    _silkeborgdata_person(staging, "sd-u1", CPR_UNKNOWN_FORMAT, superseded=True)

    metadata = _materialize(staging)
    person = _person_of(staging)

    assert (metadata["cpr_unknown_format"], metadata["cpr_unknown_format_active"]) == (3, 1)

    assert len(person) == len(_rows(staging, "SELECT practitioner_id FROM fhir.Practitioner"))
    assert person["pr-a1"] == person["pr-a2"]
    assert person["pr-a1"][1] == "REGIONSID_RG1"
    assert person["pr-b1"] == person["pr-a1"]
    assert person["pr-g1"] == person["pr-a1"]
    assert person["pr-c1"][1] == "PRACTITIONER_pr-c1"
    assert person["pr-c1"] != person["pr-a1"]
    assert person["sd-s1"] == person["pr-e1"]
    assert person["sd-s1"] != person["pr-d1"]
    assert person["sd-n1"] == person["pr-a1"]
    assert person["sd-o1"] == person["pr-a1"]
    assert _rows(
        staging,
        "SELECT antal_epj_konti, koblet_til_silkeborgdata FROM dim.Personale "
        "WHERE clean_code_Personale = 'REGIONSID_RG3'",
    ) == [(1, True)]
    assert person["pr-j1"][1] == "PRACTITIONER_pr-j1"
    assert person["pr-k1"][1] == "PRACTITIONER_pr-k1"
    assert _rows(
        staging,
        "SELECT antal_epj_konti FROM dim.Personale WHERE clean_code_Personale = 'REGIONSID_RG6'",
    ) == [(1,)]

    _backdate_stamps(staging)
    _materialize(staging)
    assert _restamped(staging) == [
        (table, 0) for table in WRITTEN_TABLES
    ], "a run without changes moved a dw_timestamp_update"

    _execute(
        staging,
        "UPDATE fhir.Practitioner SET identifier_regionsid = 'RG5' WHERE practitioner_id = ?",
        ("pr-f1",),
    )
    # pr-c1 is deleted, and a new account takes over its staff code in the same run.
    for practitioner_id in ("pr-g1", "pr-c1"):
        _execute(
            staging,
            "UPDATE fhir.Practitioner SET dw_is_deleted = 1 WHERE practitioner_id = ?",
            (practitioner_id,),
        )
        _execute(
            staging,
            "UPDATE arc.epji_practitioner SET dw_is_deleted = 1 WHERE PK = ?",
            (practitioner_id.upper(),),
        )
        _execute(
            staging,
            "UPDATE arc.epji_practitioner_identifier SET dw_is_deleted = 1 "
            "WHERE PRACTITIONER_PK = ?",
            (practitioner_id.upper(),),
        )
    _account(staging, "pr-h1", "pr-ccc1cc", None, CPR_OWN)
    _materialize(staging)
    moved = _person_of(staging)["pr-f1"]

    assert _person_of(staging)["pr-g1"] == person["pr-a1"]
    assert _rows(
        staging,
        "SELECT dw_is_deleted FROM bridge.PersonaleKonto WHERE bk_practitioner_id = 'pr-g1'",
    ) == [(True,)]

    assert _rows(
        staging,
        "SELECT bk_practitioner_id FROM bridge.PersonaleKonto "
        "WHERE bk_identifier_staff = 'pr-ccc1cc' AND dw_is_deleted = 0",
    ) == [("pr-h1",)]

    assert moved[1] == "REGIONSID_RG5"
    assert moved[0] != person["pr-f1"][0]
    assert _rows(
        staging,
        "SELECT dw_is_deleted, active, antal_epj_konti, antal_aktive_epj_konti, "
        "koblet_til_silkeborgdata, aktiv_i_silkeborgdata "
        "FROM dim.Personale WHERE clean_code_Personale = 'REGIONSID_RG4'",
    ) == [(True, False, 0, 0, False, False)]
    assert _rows(
        staging,
        "SELECT dw_is_deleted FROM dim.Personale WHERE clean_code_Personale = 'REGIONSID_RG5'",
    ) == [(False,)]
