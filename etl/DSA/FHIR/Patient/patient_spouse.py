# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The person's current spouse as a RelatedPerson beside the Patient.

One RelatedPerson per person, with an id derived from the Patient id, so a new spouse
overwrites the former one and a change of personal number does not move it. A person without
a spouse has none: an existing one is marked deleted and loses the spouse's number.
"""

import uuid
from collections.abc import Sequence

import dagster as dg
from core.fhir.deletion import mark_resources_deleted
from core.resources import FHIRDatabaseResource
from fhir.resources.R4B.codeableconcept import CodeableConcept
from fhir.resources.R4B.coding import Coding
from fhir.resources.R4B.identifier import Identifier
from fhir.resources.R4B.reference import Reference
from fhir.resources.R4B.relatedperson import RelatedPerson
from utils.fhir.identifier_systems import SYSTEM_CPR, SYSTEM_V3_ROLE_CODE

RESOURCE_TYPE = "RelatedPerson"
# dk-core-related-person has no code for a registered partner; both are the spouse.
RELATIONSHIP_SPOUSE = "SPS"


def spouse_resource_id(patient_id: str) -> str:
    """The id of the person's spouse resource; the same for the Patient's whole life."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"Patient/{patient_id}/spouse"))


def spouse_resource(patient_id: str, spouse_cpr: str) -> RelatedPerson:
    """The spouse as dk-core-related-person, without a name."""
    return RelatedPerson(
        id=spouse_resource_id(patient_id),
        patient=Reference(id=patient_id, type="Patient"),
        relationship=[
            CodeableConcept(coding=[Coding(system=SYSTEM_V3_ROLE_CODE, code=RELATIONSHIP_SPOUSE)])
        ],
        identifier=[Identifier(system=SYSTEM_CPR, value=spouse_cpr)],
    )


def write_spouses(
    context: dg.AssetExecutionContext,
    fhir_database: FHIRDatabaseResource,
    spouses: Sequence[tuple[str, str | None]],
    *,
    retire_missing: bool = True,
) -> tuple[int, int]:
    """Write each (Patient id, spouse number); mark the spouse deleted where the number is None.

    A spouse marked deleted loses its identifier in the same write. With ``retire_missing``
    false a person without a number keeps what it has. Returns the number written and the
    number marked deleted. Fails on a failed write.
    """
    resources = [spouse_resource(pid, number) for pid, number in spouses if number]
    written = 0
    if resources:
        written, failures, _ = fhir_database.batch_upsert_resources(
            resources=resources, resource_type=RESOURCE_TYPE
        )
        if failures:
            raise dg.Failure(
                description=(
                    f"Failed to post {failures} of {len(resources)} RelatedPerson resources "
                    "— checkpoint NOT advanced."
                )
            )
    retired = 0
    if retire_missing:
        retired, _ = mark_resources_deleted(
            fhir_database,
            RESOURCE_TYPE,
            [spouse_resource_id(pid) for pid, number in spouses if not number],
            remove_identifier=True,
        )
    if written or retired:
        context.log.info("RelatedPerson: %d spouse(s) written, %d marked deleted", written, retired)
    return written, retired


__all__ = [
    "RELATIONSHIP_SPOUSE",
    "RESOURCE_TYPE",
    "spouse_resource",
    "spouse_resource_id",
    "write_spouses",
]
