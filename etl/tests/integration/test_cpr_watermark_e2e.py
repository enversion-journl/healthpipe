# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The CPR watermark on a real meta.CPRLeverance, in a throwaway database on the local SQL Server.

Requires USE_REAL_DB_FOR_TESTS=true and ENABLE_TEST_WRITES=true (devcontainer).
"""

import os
from types import SimpleNamespace

import pytest
from core.resources import MSSQLResource
from DSI.csv_files.cpr import (
    ARKIVTABELLER,
    marker_arkiveret,
    naeste_leverance,
    registrer_leverance,
    sidst_indlaeste_leverance,
)
from DSI.csv_files.cpr_publication import begin_archive_publication
from infrastructure.utils.ddl_loader import execute_sql, execute_sql_file

pytestmark = [pytest.mark.integration]

DATABASE = "cpr_watermark_e2e"


@pytest.fixture
def register(real_mssql_target_staging_resource):
    """meta.CPRLeverance from its base DDL in a database of its own, dropped afterwards."""
    resource = real_mssql_target_staging_resource
    if os.getenv("ENABLE_TEST_WRITES", "false").lower() != "true":
        pytest.skip("requires ENABLE_TEST_WRITES=true")
    if resource.host != "mssql":
        pytest.fail("This fixture creates a database and requires the local mssql")
    forbindelse = {
        "host": resource.host,
        "port": resource.port,
        "user": resource.user,
        "password": resource.password,
    }
    master = MSSQLResource(database="master", **forbindelse)

    def drop():
        execute_sql(
            master,
            f"IF DB_ID('{DATABASE}') IS NOT NULL BEGIN "
            f"ALTER DATABASE [{DATABASE}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
            f"DROP DATABASE [{DATABASE}] END",
            autocommit=True,
        )

    drop()
    execute_sql(master, f"CREATE DATABASE [{DATABASE}]", autocommit=True)
    database = MSSQLResource(database=DATABASE, **forbindelse)
    execute_sql(database, "CREATE SCHEMA meta", autocommit=True)
    execute_sql_file(database, "sources/cpr/CPRLeverance.sql")
    yield database
    drop()


def _indlaes_i_ext(database, navn: str, forrige: str) -> None:
    """The register calls ext_cpr makes after it has loaded a delivery."""
    leverance = SimpleNamespace(
        navn=navn,
        art="grundudtraek" if navn.endswith("l208110") else "aendring",
        produktionsdato="20" + navn[1:7],
        opgavenr=navn[-6:],
        forrige_produktionsdato=forrige,
        records_i_slutrecord=2,
        records_laest=2,
    )
    registrer_leverance(database, leverance)
    begin_archive_publication(database, leverance.produktionsdato, len(ARKIVTABELLER))


def test_a_failed_archive_of_the_base_extract_keeps_the_watermark_on_its_date(register, tmp_path):
    """After the change extract is archived and arc_cpr fails on the base extract of the same
    date, the next selection takes the base extract again, not the change extract."""
    for navn in ("d261119.l208109", "d261120.l208109", "d261120.l208110", "d261121.l208109"):
        (tmp_path / navn).touch()
    _indlaes_i_ext(register, "d261119.l208109", "20261118")
    marker_arkiveret(register, "20261119")
    _indlaes_i_ext(register, "d261120.l208109", "20261119")
    marker_arkiveret(register, "20261120")
    _indlaes_i_ext(register, "d261120.l208110", "20261119")

    sidst, sidst_var_grundudtraek = sidst_indlaeste_leverance(register)
    assert (sidst, sidst_var_grundudtraek) == ("20261120", False)
    assert naeste_leverance(str(tmp_path), sidst, sidst_var_grundudtraek) == str(
        tmp_path / "d261120.l208110"
    )

    marker_arkiveret(register, "20261120")
    sidst, sidst_var_grundudtraek = sidst_indlaeste_leverance(register)
    assert (sidst, sidst_var_grundudtraek) == ("20261120", True)
    assert naeste_leverance(str(tmp_path), sidst, sidst_var_grundudtraek) == str(
        tmp_path / "d261121.l208109"
    )
