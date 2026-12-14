# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The spouse as a RelatedPerson: one per person, keyed on the Patient id."""

import dagster as dg
import pytest
from DSA.FHIR.Patient import patient_spouse as modul
from DSA.FHIR.Patient.patient_spouse import spouse_resource, spouse_resource_id, write_spouses
from utils.fhir.identifier_systems import SYSTEM_CPR, SYSTEM_V3_ROLE_CODE

pytestmark = pytest.mark.unit

SPOUSE = "0000000002"


def test_the_resource_points_at_the_patient_and_carries_only_the_spouses_number():
    resource = spouse_resource("p-1", SPOUSE)
    assert (resource.patient.id, resource.patient.type) == ("p-1", "Patient")
    coding = resource.relationship[0].coding[0]
    assert (coding.system, coding.code) == (SYSTEM_V3_ROLE_CODE, "SPS")
    assert [(i.system, i.value) for i in resource.identifier] == [(SYSTEM_CPR, SPOUSE)]
    assert resource.name is None


def test_the_id_follows_the_patient_and_not_the_spouse():
    """A new spouse overwrites the former one; another person gets another resource."""
    assert spouse_resource("p-1", SPOUSE).id == spouse_resource("p-1", "0000000003").id
    assert spouse_resource_id("p-1") != spouse_resource_id("p-2")


class _Database:
    def __init__(self, failures=0):
        self.upserted = []
        self.failures = failures

    def batch_upsert_resources(self, *, resources, resource_type):
        self.upserted.append((resource_type, [r.id for r in resources]))
        return len(resources) - self.failures, self.failures, []


def test_a_person_with_a_spouse_is_written_and_one_without_loses_the_number(monkeypatch):
    marked = []

    def _mark(database, resource_type, row_ids, *, remove_identifier=False):
        assert remove_identifier
        marked.append((resource_type, list(row_ids)))
        return len(marked[-1][1]), 0

    monkeypatch.setattr(modul, "mark_resources_deleted", _mark)
    db = _Database()
    result = write_spouses(dg.build_asset_context(), db, [("p-1", SPOUSE), ("p-2", None)])
    assert db.upserted == [("RelatedPerson", [spouse_resource_id("p-1")])]
    assert marked == [("RelatedPerson", [spouse_resource_id("p-2")])]
    assert result == (1, 1)


def test_a_failed_write_fails_the_run(monkeypatch):
    monkeypatch.setattr(modul, "mark_resources_deleted", lambda *a, **k: (0, 0))
    with pytest.raises(dg.Failure):
        write_spouses(dg.build_asset_context(), _Database(failures=1), [("p-1", SPOUSE)])
