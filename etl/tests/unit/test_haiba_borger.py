# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Tests for HAIBA's Patient stubs, written through patient_service, and the dw_ek_Borger lookup."""

from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest
from core.fhir.direct_upsert import UpsertResult
from DSA.FHIR.Patient import patient_service
from DSA.FHIR.Patient.Patient_HAIBA import post_missing_patients
from DSA.FHIR.Patient.patient_identity import IdentityResolution, Person
from DSA.SQL.dm.haiba import DM_TABLES, build_rebuild_sql

pytestmark = pytest.mark.unit


class _FakeFhirDatabase:
    """Aidbox stand-in: records what was written and gives new resources an id."""

    def __init__(self, fejl: int = 0):
        self.posted: list[str] = []
        self._fejl = fejl
        self.mark_stale = MagicMock()
        self.safe_clear_identifier_caches_for_resources = MagicMock()

    def batch_upsert_resources(self, resources, resource_type, **kwargs):
        for n, r in enumerate(resources):
            if not r.id:
                r.id = f"ny-{n}"
        self.posted = [r.identifier[0].value for r in resources]
        return UpsertResult(
            len(resources) - self._fejl,
            self._fejl,
            ["driver text with 0101011234"] * self._fejl,
            written_ids=frozenset(r.id for r in resources),
        )


def _kendt(monkeypatch, known: dict[str, str]):
    """Make identity resolution know exactly these CPRs, without EPJ rows or register."""

    @contextmanager
    def _uden_register(mssql):
        yield SimpleNamespace(available=False, members=lambda c: set(), persons=lambda p: {})

    monkeypatch.setattr(patient_service, "open_register", _uden_register)

    def _resolve(request, mssql, fhir_database, rows=(), members=None):
        persons = [
            Person(key=c, cprs=(c,), epj_ids=(), rows=(), fhir_id=known[c])
            for c in sorted(request.cprs)
            if c in known
        ]
        return IdentityResolution(
            persons=persons,
            by_ifdb_id={},
            by_cpr={p.key: p for p in persons},
            unknown_ifdb_ids=(),
            unknown_cprs=tuple(sorted(c for c in request.cprs if c not in known)),
        )

    monkeypatch.setattr(patient_service, "resolve", _resolve)
    monkeypatch.setattr(
        patient_service, "prepare_resources_for_upsert", lambda **kw: kw["resources"]
    )


def test_a_cpr_aidbox_already_holds_is_never_posted_over(monkeypatch):
    """The upsert replaces the whole resource, so posting a CPR-only stub onto an
    existing patient's id would erase its name, birth date and addresses. Tier C
    comes from fhir.Patient, which lags Aidbox, so this case is reachable on any
    rerun before sof_patient_dfm has caught up."""
    _kendt(monkeypatch, {"0101010101": "existing-uuid"})
    fake = _FakeFhirDatabase()
    posted, failed, skipped = post_missing_patients(
        dg.build_asset_context(), MagicMock(), fake, ["0101010101", "0202020202"]
    )
    assert fake.posted == ["0202020202"]
    assert (posted, failed, skipped) == (1, 0, 1)


def test_a_rerun_posts_nothing_once_aidbox_holds_every_cpr(monkeypatch):
    """Second pass of the capped flow the config recommends: the CPRs the first
    run created must not become a second set of resources."""
    _kendt(monkeypatch, {"0101010101": "uuid-a", "0202020202": "uuid-b"})
    fake = _FakeFhirDatabase()
    posted, failed, skipped = post_missing_patients(
        dg.build_asset_context(), MagicMock(), fake, ["0101010101", "0202020202"]
    )
    assert fake.posted == []
    assert (posted, failed, skipped) == (0, 0, 2)


def test_a_failed_upsert_is_a_hard_error_that_carries_only_the_count(monkeypatch):
    """failed_ids carries driver error text of unbounded provenance, and the
    only data in these resources IS the CPR — a failure may put nothing but
    the count in the message."""
    cpr = "0101011234"
    _kendt(monkeypatch, {})
    context = MagicMock()
    with pytest.raises(dg.Failure) as fejl:
        post_missing_patients(context, MagicMock(), _FakeFhirDatabase(fejl=1), [cpr])
    assert cpr not in str(fejl.value)
    assert "1 of 1" in str(fejl.value)
    logged = " | ".join(
        " ".join(str(arg) for arg in logged_call.args)
        for method in ("debug", "info", "warning", "error", "exception", "critical")
        for logged_call in getattr(context.log, method).call_args_list
    )
    assert cpr not in logged


@pytest.mark.parametrize("t", DM_TABLES, ids=lambda t: t.dm_table)
def test_only_case_tables_resolve_a_borger(t):
    """The agg tables carry no person data at all; joining them to a borger
    lookup would be meaningless work on 8M rows."""
    sql = build_rebuild_sql(t)

    if t.cpr_column:
        assert "#borger" in sql
        assert "[dw_ek_Borger]" in sql
    else:
        assert "#borger" not in sql
        assert "[dw_ek_Borger]" not in sql
