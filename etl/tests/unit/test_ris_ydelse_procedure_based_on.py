# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Tests for RIS_YDELSE Procedure -> ServiceRequest linkage."""

import pytest
from DSA.FHIR.Procedure.Procedure_IFDB_RisYdelse_dfm import _transform_ris_ydelse_to_fhir
from DSA.FHIR.ServiceRequest.ServiceRequest_IFDB_dfm import (
    _transform_ris_ydelse_to_service_requests,
)
from utils.fhir.identifier_systems import SYSTEM_IFDB_RIS_YDELSE

pytestmark = pytest.mark.unit

SAMPLE_XML = """<rekvisition>
  <service>
    <kode>UXRC00</kode>
  </service>
</rekvisition>"""


class _MockContext:
    class _Log:
        def info(self, *a, **kw):
            pass

        def warning(self, *a, **kw):
            pass

    log = _Log()


def _row(objekt_id: object) -> dict:
    return {
        "OBJEKT_ID": objekt_id,
        "MODTIDSPUNKT": "2025-02-01T10:00:00",
        "SLETTET": 0,
        "PATIENT_ID": "PAT-1",
        "ENCOUNTER_ID": "ENC-1",
        "EPISODE_OF_CARE_ID": "EOC-1",
        "XML": SAMPLE_XML,
        "UDFOERT_TIDSPUNKT": "2025-02-01T11:00:00",
        "OPDATERET_TID": "2025-02-01T12:00:00",
        "STATE": "FINAL_REPORT",
        "TYPE": "RIS_SERVICE",
    }


@pytest.mark.parametrize(
    ("objekt_id", "expected"),
    [(12345.0, "12345:1"), ("RIS-1", "RIS-1:1")],
    ids=["oracle_number_as_float", "non_numeric_unchanged"],
)
def test_ris_procedure_based_on_matches_service_request_identifier(objekt_id, expected):
    """Oracle NUMBER OBJEKT_ID arrives as a float. Both transforms must normalize it
    to the same value-space, otherwise Procedure.basedOn never resolves the
    ServiceRequest."""
    procedures = _transform_ris_ydelse_to_fhir([_row(objekt_id)], _MockContext())
    service_requests, _ = _transform_ris_ydelse_to_service_requests(
        [_row(objekt_id)], _MockContext(), shak_to_sor={}
    )

    assert len(procedures) == 1
    assert len(service_requests) == 1
    proc = procedures[0]
    sr = service_requests[0]

    assert proc.basedOn[0].type == "ServiceRequest"
    assert proc.basedOn[0].identifier.system == SYSTEM_IFDB_RIS_YDELSE
    assert sr.identifier[0].system == SYSTEM_IFDB_RIS_YDELSE
    assert proc.basedOn[0].identifier.value == sr.identifier[0].value == expected
    assert proc.identifier[0].value == expected
