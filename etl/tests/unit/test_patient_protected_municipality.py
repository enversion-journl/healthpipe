# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for storing protected persons' municipality periods."""

from contextlib import contextmanager
from datetime import datetime

import pytest
from DSA.FHIR.Patient import patient_protected_municipality as modul
from DSA.FHIR.Patient.patient_builder import MunicipalityPeriod
from mssql_python.exceptions import OperationalError

pytestmark = pytest.mark.unit

# The errors mssql-python raises for SQL Server's 1205 (SQLSTATE 40001) and a dropped link (08S01).
DEADLOCK = OperationalError(
    driver_error="Serialization failure",
    ddbc_error="Transaction was deadlocked on lock resources with another process",
)
LINK_FAILURE = OperationalError(
    driver_error="Communication link failure", ddbc_error="TCP Provider: connection reset"
)

WRITTEN = [
    ("patient-a", (MunicipalityPeriod(start=datetime(2010, 1, 1), kommunekode="0461"),)),
    ("patient-b", None),
]


class _FakeCursor:
    def __init__(self, failure: Exception | None):
        self.failure = failure
        self.rowcount = -1

    def execute(self, sql: str, *params) -> None:
        if sql.lstrip().startswith("WITH target"):
            if self.failure is not None:
                raise self.failure
            self.rowcount = len(WRITTEN)

    def executemany(self, sql: str, rows) -> None:
        pass

    def close(self) -> None:
        pass


class _FakeConnection:
    def __init__(self, failure: Exception | None):
        self.failure = failure

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self.failure)

    def commit(self) -> None:
        pass


class _FakeMSSQL:
    """Each connection fails the MERGE with the next queued error, then succeeds."""

    def __init__(self, failures: list[Exception]):
        self.failures = list(failures)
        self.connections = 0

    @contextmanager
    def get_connection(self):
        self.connections += 1
        yield _FakeConnection(self.failures.pop(0) if self.failures else None)


@pytest.mark.parametrize(
    ("failures", "expected_connections", "expected_error"),
    [
        pytest.param([DEADLOCK], 2, None, id="deadlock-once-then-stored"),
        pytest.param(
            [DEADLOCK] * modul.DEADLOCK_ATTEMPTS,
            modul.DEADLOCK_ATTEMPTS,
            DEADLOCK,
            id="deadlock-every-attempt-raises",
        ),
        pytest.param([LINK_FAILURE], 1, LINK_FAILURE, id="other-error-raises-at-once"),
    ],
)
def test_only_a_deadlock_victim_is_stored_again(
    monkeypatch, failures, expected_connections, expected_error
):
    monkeypatch.setattr(modul.time, "sleep", lambda seconds: None)
    mssql = _FakeMSSQL(failures)

    if expected_error is None:
        assert modul.store_protected_periods(mssql, WRITTEN) == len(WRITTEN)
    else:
        with pytest.raises(OperationalError) as raised:
            modul.store_protected_periods(mssql, WRITTEN)
        assert raised.value is expected_error
    assert mssql.connections == expected_connections
