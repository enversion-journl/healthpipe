# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""dso_infra_linked_server checks its server permissions before it creates the linked server."""

from contextlib import contextmanager

import dagster as dg
import pytest
from infrastructure.assets import linked_server

pytestmark = pytest.mark.unit

CONFIG = {
    "host": "staging-host",
    "port": 1433,
    "database": "DW",
    "user": "staging_user",
    "password": "secret",
    "name": "STAGING_LINK",
    "datasrc": "staging-host,1433",
    "provstr": "",
}


class FakeDso:
    def __init__(self, sysadmin, setupadmin, alter_any_login, link=None):
        self.permissions = (sysadmin, setupadmin, alter_any_login)
        self.link = link
        self.statements: list[str] = []
        self._last = ""

    def cursor(self):
        return self

    def execute(self, sql, *params):
        self._last = sql
        self.statements.append(sql)

    def fetchone(self):
        if "EngineEdition" in self._last:
            return (3, "Enterprise Edition")
        if "COUNT(*) FROM sys.servers" in self._last:
            return (1 if self.link else 0,)
        if "SELECT data_source, provider_string" in self._last:
            return self.link
        if "IS_SRVROLEMEMBER" in self._last:
            return self.permissions
        if "SYSTEM_USER" in self._last:
            return ("dagster_dso_dev",)
        if "is_rpc_out_enabled" in self._last:
            return (CONFIG["name"], "MSOLEDBSQL", CONFIG["datasrc"], True, True)
        raise AssertionError(f"Unexpected statement: {self._last}")

    def close(self):
        pass

    @contextmanager
    def get_connection(self):
        yield self


@pytest.mark.parametrize(
    ("permissions", "expected_grants", "missing_grants"),
    [
        ((0, 1, 0), ["GRANT ALTER ANY LOGIN TO [dagster_dso_dev];"], ["ALTER SERVER ROLE"]),
        (
            (0, 0, 1),
            ["ALTER SERVER ROLE [setupadmin] ADD MEMBER [dagster_dso_dev];"],
            ["GRANT ALTER ANY LOGIN TO"],
        ),
        (
            (0, 0, 0),
            [
                "ALTER SERVER ROLE [setupadmin] ADD MEMBER [dagster_dso_dev];",
                "GRANT ALTER ANY LOGIN TO [dagster_dso_dev];",
            ],
            [],
        ),
    ],
)
def test_missing_permission_raises_before_linked_server_is_created(
    monkeypatch, permissions, expected_grants, missing_grants
):
    monkeypatch.setattr(linked_server, "get_linked_server_config", lambda: CONFIG)
    dso = FakeDso(*permissions)

    with dg.build_asset_context() as context, pytest.raises(PermissionError) as error:
        linked_server.dso_infra_linked_server(context, dso)

    message = str(error.value)
    assert all(grant in message for grant in expected_grants)
    assert not any(grant in message for grant in missing_grants)
    assert not any("sp_addlinkedserver" in statement for statement in dso.statements)


def test_existing_link_without_drift_needs_no_permissions(monkeypatch):
    monkeypatch.setattr(linked_server, "get_linked_server_config", lambda: CONFIG)
    dso = FakeDso(0, 0, 0, link=(CONFIG["datasrc"], f"UID={CONFIG['user']}"))

    with dg.build_asset_context() as context:
        result = linked_server.dso_infra_linked_server(context, dso)

    assert result.metadata["connectivity_status"] == "verified"
    assert not any("sp_dropserver" in statement for statement in dso.statements)
    assert not any("sp_addlinkedserver" in statement for statement in dso.statements)


def test_setupadmin_with_alter_any_login_creates_the_linked_server(monkeypatch):
    monkeypatch.setattr(linked_server, "get_linked_server_config", lambda: CONFIG)
    dso = FakeDso(0, 1, 1)

    with dg.build_asset_context() as context:
        result = linked_server.dso_infra_linked_server(context, dso)

    assert result.metadata["connectivity_status"] == "created and verified"
    assert any("sp_addlinkedserver" in statement for statement in dso.statements)
    assert any("sp_addlinkedsrvlogin" in statement for statement in dso.statements)
