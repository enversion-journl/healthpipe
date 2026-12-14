# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Robustness tests for unexpected source data changes and flag variations.
"""

import pytest
from DSA.FHIR.Observation.observation_dict_builder import _build_observation_from_row_dict
from utils.fhir.is_deleted_extension import EXTENSION_FHIR_IS_DELETED


@pytest.mark.unit
def test_observation_deleted_with_draft_kladde_sets_entered_in_error_and_extension() -> None:
    row = {
        "OBJEKT_ID": "obs-2",
        "PATIENT_ID": "pat-1",
        "ENCOUNTER_ID": "enc-1",
        "EPISODE_OF_CARE_ID": "ep-1",
        "AKTIVITETTYPE_KODE": "a1",
        "AKTIVITETTYPE_KODETEKST": "Aktivitet",
        "RESULTATTYPE_KODE": "R1",
        "RESULTATTYPE_KODETEKST": "Resultat",
        "OVERSKRIFT": "Titel",
        "KLADDE": "true",
        "PERIOD_START": "2026-01-01T10:00:00",
        "SLETTET": "true",
    }
    _rid, obs = _build_observation_from_row_dict(row, [("Kode", "Vaerdi")])
    assert obs["status"] == "entered-in-error"
    assert obs.get("extension") is not None
    is_deleted = [ext for ext in obs["extension"] if ext.get("url") == EXTENSION_FHIR_IS_DELETED]
    assert len(is_deleted) == 1
    assert is_deleted[0].get("valueInteger") == 1
