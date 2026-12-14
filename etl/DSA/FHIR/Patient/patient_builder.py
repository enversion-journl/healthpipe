# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The builder: one Patient from several sources' contributions, merged by ``field_ownership``.

Pure transformation without database lookups or writes. For each field the first owner that has
the field wins; for identifier and extension this applies per system and per url respectively,
and the winner supplies all its elements in the group. Lists follow the canonical order of the
sources. A field without an owner, a field the source does not own, and two contributions from
the same source are hard failures.

After the merge the builder lifts the municipality and parish of residence onto Patient. For a
person with name and address protection it instead replaces name and addresses with the standard
texts and leaves out both; the municipality per address period is returned beside the
resource, for the staging table ``ref.BeskyttetPatientKommune`` only.
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime

from DSA.FHIR.Patient.patient_ownership import PATIENT_OWNERSHIP, SOURCE_IFDB, USE_OFFICIAL
from DSA.FHIR.utils.code_normalization import normalize_municipality_code
from DSA.FHIR.utils.field_ownership import (
    Contribution,
    apply_provenance,
    by_source,
    merged_fields,
    winner,
)
from DSA.FHIR.utils.sql_on_fhir.period_keys import (
    PERIOD_START_SENTINEL,
    normalize_fhir_datetime,
)
from fhir.resources.R4B.address import Address
from fhir.resources.R4B.codeableconcept import CodeableConcept
from fhir.resources.R4B.coding import Coding
from fhir.resources.R4B.extension import Extension
from fhir.resources.R4B.humanname import HumanName
from fhir.resources.R4B.patient import Patient
from utils.fhir.fhir_extensions import (
    EXTENSION_ADDRESS_PARISH,
    EXTENSION_ADDRESS_PROTECTION,
    EXTENSION_DK_MUNICIPALITY_CODES,
    EXTENSION_RESIDENCE_MUNICIPALITY,
    EXTENSION_RESIDENCE_PARISH,
    EXTENSION_SPOUSE_IDENTIFIER,
)
from utils.fhir.identifier_systems import SYSTEM_DK_MUNICIPALITY_CODES
from utils.fhir.protection import ADDRESS_PROTECTED_TEXT, NAME_PROTECTED_TEXT


def _merged_fields(bidrag: Sequence[Contribution]) -> dict:
    """The patient's fields according to the ownership table, before they become a resource."""
    pr_kilde = by_source(PATIENT_OWNERSHIP, bidrag)
    felter = merged_fields(PATIENT_OWNERSHIP, pr_kilde)
    # Protection: a yes from one owner wins over another owner's no.
    beskyttet = winner(
        PATIENT_OWNERSHIP,
        f"extension:{EXTENSION_ADDRESS_PROTECTION}",
        pr_kilde,
        lambda p: _is_protected(p.extension or []),
    )
    if beskyttet is not None and felter.get("extension"):
        ja = next(e for e in pr_kilde[beskyttet].extension if e.url == EXTENSION_ADDRESS_PROTECTION)
        felter["extension"] = [
            ja if e.url == EXTENSION_ADDRESS_PROTECTION else e for e in felter["extension"]
        ]
    return felter


def assemble(bidrag: Sequence[Contribution]) -> Patient:
    """Merge the contributions into one Patient by the ownership table. Without id and meta."""
    return Patient(**_merged_fields(bidrag))


def _municipality_code(address: Address) -> str | None:
    """The address's municipality code from the dk-core extension, four digits when numeric."""
    for extension in address.extension or []:
        if extension.url != EXTENSION_DK_MUNICIPALITY_CODES:
            continue
        concept = extension.valueCodeableConcept
        for coding in (concept.coding if concept is not None else None) or []:
            if coding.code:
                return normalize_municipality_code(coding.code)
    return None


def _residence_municipality(addresses: Sequence[Address]) -> str | None:
    """The municipality code of the current address, four digits as in the code system."""
    current = [a for a in addresses if a.use != "old"]
    if not current:
        return None
    return _municipality_code(current[-1])


def _residence_parish(addresses: Sequence[Address]) -> Extension | None:
    """The current address's parish, as the address carries it."""
    current = [a for a in addresses if a.use != "old"]
    if not current:
        return None
    for extension in current[-1].extension or []:
        if extension.url == EXTENSION_ADDRESS_PARISH and extension.valueCodeableConcept:
            return Extension(
                url=EXTENSION_RESIDENCE_PARISH,
                valueCodeableConcept=extension.valueCodeableConcept,
            )
    return None


def _is_protected(extensions: Sequence[Extension]) -> bool:
    return any(e.url == EXTENSION_ADDRESS_PROTECTION and e.valueBoolean is True for e in extensions)


def is_protected_patient(patient: Patient) -> bool:
    """True when the resource carries name and address protection."""
    return _is_protected(patient.extension or [])


@dataclass(frozen=True)
class MunicipalityPeriod:
    """One address period's municipality, keyed on the start fhir.Patient_Address would store."""

    start: datetime
    kommunekode: str | None


def municipality_periods(addresses: Sequence[Address]) -> tuple[MunicipalityPeriod, ...]:
    """The addresses' periods with municipality, one per start, ordered by start.

    Without an address, one period from the sentinel start without a municipality, as
    fhir.Patient_Address stores it.
    """
    by_start: dict[datetime, MunicipalityPeriod] = {}
    for address in addresses:
        period = address.period
        start = normalize_fhir_datetime(period.start if period is not None else None)
        # On the same start the current address wins, as the CPR contribution keeps it.
        if start in by_start and address.use == "old":
            continue
        by_start[start] = MunicipalityPeriod(
            start=start,
            kommunekode=_municipality_code(address),
        )
    if not by_start:
        return (MunicipalityPeriod(start=PERIOD_START_SENTINEL, kommunekode=None),)
    return tuple(by_start[start] for start in sorted(by_start))


def shield(felter: dict) -> dict:
    """Municipality and parish of residence on Patient; if protected, name and addresses as
    standard text, neither of the two and no spouse."""
    felter = dict(felter)
    extensions = list(felter.get("extension") or [])
    if _is_protected(extensions):
        felter["name"] = [
            HumanName(use=USE_OFFICIAL, family=NAME_PROTECTED_TEXT, text=NAME_PROTECTED_TEXT)
        ]
        felter["address"] = [Address(use="home", line=[ADDRESS_PROTECTED_TEXT])]
        # The spouse's own record usually carries the shared address.
        felter["extension"] = [e for e in extensions if e.url != EXTENSION_SPOUSE_IDENTIFIER]
        return felter
    addresses = felter.get("address") or []
    code = _residence_municipality(addresses)
    if code:
        extensions.append(
            Extension(
                url=EXTENSION_RESIDENCE_MUNICIPALITY,
                valueCodeableConcept=CodeableConcept(
                    coding=[Coding(system=SYSTEM_DK_MUNICIPALITY_CODES, code=code)]
                ),
            )
        )
    parish = _residence_parish(addresses)
    if parish is not None:
        extensions.append(parish)
    if code or parish is not None:
        felter["extension"] = extensions
    return felter


@dataclass(frozen=True)
class BuiltPatient:
    """The resource to write, a protected person's municipality per address period, and the
    spouse's personal number for the person's RelatedPerson."""

    patient: Patient
    protected_periods: tuple[MunicipalityPeriod, ...] | None
    spouse_cpr: str | None = None


def _without_spouse(felter: dict) -> tuple[dict, str | None]:
    """The fields without the spouse extension, and the spouse's personal number."""
    extensions = felter.get("extension") or []
    spouse = next(
        (
            e.valueIdentifier.value
            for e in extensions
            if e.url == EXTENSION_SPOUSE_IDENTIFIER and e.valueIdentifier is not None
        ),
        None,
    )
    felter = dict(felter)
    felter["extension"] = [e for e in extensions if e.url != EXTENSION_SPOUSE_IDENTIFIER] or None
    return felter, spouse


def build_with_periods(
    bidrag: Sequence[Contribution], bevarede_kilder: Iterable[str] = ()
) -> BuiltPatient:
    """``build``, plus the protected person's municipality periods (None when not protected)."""
    felter = _merged_fields(bidrag)
    periods = (
        municipality_periods(felter.get("address") or [])
        if _is_protected(felter.get("extension") or [])
        else None
    )
    shielded, spouse = _without_spouse(shield(felter))
    patient = apply_provenance(
        PATIENT_OWNERSHIP,
        Patient(**shielded),
        [*(b.source for b in bidrag), *bevarede_kilder],
    )
    return BuiltPatient(patient=patient, protected_periods=periods, spouse_cpr=spouse)


def build(bidrag: Sequence[Contribution], bevarede_kilder: Iterable[str] = ()) -> Patient:
    """Assemble, protect and apply provenance. What is to be written — still without id.

    ``bevarede_kilder`` are sources the resource is already tagged with that do not contribute now.
    """
    return build_with_periods(bidrag, bevarede_kilder).patient


# ---------------------------------------------------------------------------
# The EPJ contribution
# ---------------------------------------------------------------------------


def contributions_from_ifdb(patient_rows: list[dict], context) -> list[Contribution]:
    """The EPJ contribution per person, produced by the existing EPJ transform."""
    # Late import: the ownership table must be importable without the Dagster asset.
    from DSA.FHIR.Patient.patient_ifdb_contribution import _transform_patient_rows_to_fhir

    return [
        Contribution(source=SOURCE_IFDB, resource=p)
        for p in _transform_patient_rows_to_fhir(patient_rows, context)
    ]


__all__ = [
    "BuiltPatient",
    "MunicipalityPeriod",
    "contributions_from_ifdb",
    "build",
    "build_with_periods",
    "assemble",
    "is_protected_patient",
    "municipality_periods",
    "shield",
]
