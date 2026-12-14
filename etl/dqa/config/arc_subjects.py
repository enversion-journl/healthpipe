# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
DQA subjects for the IFDB archive tables (arc.* on the Staging server / DSA).

Each arc table is reconciled weekly against its IFDB Oracle source with
``source_archive_reconciliation``: every current IFDB merge key must be archived
(missing_in_arc = archive gap), and arc keys absent from IFDB must be soft-deleted
(dw_is_deleted) rather than left stale. This is the upstream half of the lineage
IFDB -> arc -> fhir.

The subjects are built by ``dqa.config.arc_common.build_arc_subject``: the key is
the archive's merge key (Location is keyed by ``(OBJECT_ID, PERIOD_START)``), and
the missing direction is bounded by the extract's flow-start ceiling. The gaps are
queued for ``dqa_arc_remediation``. Anchors are ``dqa_arc_ifdb_<entity>_weekly`` in
``dqa_arc_ifdb_weekly_job``.
"""

from __future__ import annotations

from typing import Any

from dqa.config.arc_common import ArchiveSource, build_arc_subject
from dqa.model import DqaSubject
from DSI.oracle.ifdb_archive import (
    ABSENCE_ARCHIVE_CONFIG,
    ADM_PROCEDURE_SUPPL_CODES_ARCHIVE_CONFIG,
    ADMINISTRATIVE_PROCEDURE_ARCHIVE_CONFIG,
    AKTIVITETSRESULTAT_ARCHIVE_CONFIG,
    AKTIVITETSUDFOERELSE_ARCHIVE_CONFIG,
    AKTIVITETSUDFOERELSE_SPECIALE_ARCHIVE_CONFIG,
    BOM_IFDB_AFTALE_ARCHIVE_CONFIG,
    BOM_IFDB_AFTALERESSOURCEDELTAGER_ARCHIVE_CONFIG,
    BOM_IFDB_ORGENHED_SOR_ARCHIVE_CONFIG,
    BOM_IFDB_PATIENTINFO_ARCHIVE_CONFIG,
    BOM_IFDB_RESSOURCE_ARCHIVE_CONFIG,
    DIAGNOSE_ARCHIVE_CONFIG,
    DIAGNOSE_TILLAEGSKODE_ARCHIVE_CONFIG,
    ENCOUNTER_ARCHIVE_CONFIG,
    ENCOUNTER_BED_SPACE_HISTORY_ARCHIVE_CONFIG,
    EOC_ARCHIVE_CONFIG,
    EVENTMARKER_ARCHIVE_CONFIG,
    HENVISNING_ARCHIVE_CONFIG,
    HENVISNING_HISTORIK_ARCHIVE_CONFIG,
    LOCATION_ARCHIVE_CONFIG,
    PAS_DIAGNOSE_ARCHIVE_CONFIG,
    PAS_DIAGNOSE_ENCOUNTER_REF_ARCHIVE_CONFIG,
    PAS_DIAGNOSE_HENVISNING_REF_ARCHIVE_CONFIG,
    PAS_DIAGNOSE_TILLAEGSKODE_ARCHIVE_CONFIG,
    PATIENT_ARCHIVE_CONFIG,
    REFERRALINFORMATION_ARCHIVE_CONFIG,
    RIS_YDELSE_ARCHIVE_CONFIG,
    SENGEENHED_ARCHIVE_CONFIG,
    SENGEENHED_DISPONIBLE_ARCHIVE_CONFIG,
    SENGEENHED_NORMEREDE_ARCHIVE_CONFIG,
    ifdb_archive_assets,
)
from DSI.oracle.ifdb_extract import (
    ABSENCE_EXTRACT_CONFIG,
    ADM_PROCEDURE_SUPPL_CODES_EXTRACT_CONFIG,
    ADMINISTRATIVE_PROCEDURE_EXTRACT_CONFIG,
    AKTIVITETSRESULTAT_EXTRACT_CONFIG,
    AKTIVITETSUDFOERELSE_EXTRACT_CONFIG,
    AKTIVITETSUDFOERELSE_SPECIALE_EXTRACT_CONFIG,
    BOM_IFDB_AFTALE_EXTRACT_CONFIG,
    BOM_IFDB_AFTALERESSOURCEDELTAGER_EXTRACT_CONFIG,
    BOM_IFDB_ORGENHED_SOR_EXTRACT_CONFIG,
    BOM_IFDB_PATIENTINFO_EXTRACT_CONFIG,
    BOM_IFDB_RESSOURCE_EXTRACT_CONFIG,
    DIAGNOSE_EXTRACT_CONFIG,
    DIAGNOSE_TILLAEGSKODE_EXTRACT_CONFIG,
    ENCOUNTER_BED_SPACE_HISTORY_EXTRACT_CONFIG,
    ENCOUNTER_EXTRACT_CONFIG,
    EOC_EXTRACT_CONFIG,
    EVENTMARKER_EXTRACT_CONFIG,
    HENVISNING_EXTRACT_CONFIG,
    HENVISNING_HISTORIK_EXTRACT_CONFIG,
    LOCATION_EXTRACT_CONFIG,
    PAS_DIAGNOSE_ENCOUNTER_REF_EXTRACT_CONFIG,
    PAS_DIAGNOSE_EXTRACT_CONFIG,
    PAS_DIAGNOSE_HENVISNING_REF_EXTRACT_CONFIG,
    PAS_DIAGNOSE_TILLAEGSKODE_EXTRACT_CONFIG,
    PATIENT_EXTRACT_CONFIG,
    REFERRALINFORMATION_EXTRACT_CONFIG,
    RIS_YDELSE_EXTRACT_CONFIG,
    SENGEENHED_DISPONIBLE_EXTRACT_CONFIG,
    SENGEENHED_EXTRACT_CONFIG,
    SENGEENHED_NORMEREDE_EXTRACT_CONFIG,
)

IFDB_ARC_SOURCE = ArchiveSource(
    name="ifdb",
    dialect="oracle",
    source_resource="ifdb_oracle",
    monitored_jobs=("ifdb_dfm_daily_job",),
    deleted_column="dw_is_deleted",
    remediation=True,
)

# The IFDB archive assets are named arc_<entity>_ifdb, not arc_<archive target table>.
_ARC_ASSET_BY_EXT = {
    dep.path[-1]: asset.key.path[-1]
    for asset in ifdb_archive_assets
    for dep in asset.asset_deps[asset.key]
    if dep.path[-1].startswith("ext_")
}

# (name, arc_table, ifdb_oracle_source_table, archive_config, extract_config
#  [, normalize_columns]); name -> anchor dqa_<name>_weekly.
# A join-delta extract's bound column lives on the parent, so its subject repeats
# the join as a derived table -- otherwise the column isn't in scope (ORA-00904).
_ARC: list[tuple[Any, ...]] = [
    (
        "arc_ifdb_encounter",
        "arc.ifdb_encounter",
        "IFDB.ENCOUNTER",
        ENCOUNTER_ARCHIVE_CONFIG,
        ENCOUNTER_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_episode_of_care",
        "arc.ifdb_episode_of_care",
        "IFDB.EPISODE_OF_CARE",
        EOC_ARCHIVE_CONFIG,
        EOC_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_patient",
        "arc.ifdb_patient",
        "IFDB.PATIENT_OPLYSNINGER_COLUMNA",
        PATIENT_ARCHIVE_CONFIG,
        PATIENT_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_location",
        "arc.ifdb_location",
        "(SELECT l.OBJECT_ID, l.PERIOD_START, e.IFDB_MODIFICATION_DATETIME "
        "FROM IFDB.LOCATION l "
        "INNER JOIN IFDB.ENCOUNTER e ON e.OBJECT_ID = l.OBJECT_ID) loc",
        LOCATION_ARCHIVE_CONFIG,
        LOCATION_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_diagnose",
        "arc.ifdb_diagnose",
        "IFDB.DIAGNOSE",
        DIAGNOSE_ARCHIVE_CONFIG,
        DIAGNOSE_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_diagnose_tillaegskode",
        "arc.ifdb_diagnose_tillaegskode",
        "IFDB.DIAGNOSE_TILLAEGSKODE",
        DIAGNOSE_TILLAEGSKODE_ARCHIVE_CONFIG,
        DIAGNOSE_TILLAEGSKODE_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_pas_diagnose",
        "arc.ifdb_pas_diagnose",
        "IFDB.PAS_DIAGNOSE",
        PAS_DIAGNOSE_ARCHIVE_CONFIG,
        PAS_DIAGNOSE_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_pas_diagnose_encounter_ref",
        "arc.ifdb_pas_diagnose_encounter_ref",
        "IFDB.PAS_DIAGNOSE_ENCOUNTER_REF",
        PAS_DIAGNOSE_ENCOUNTER_REF_ARCHIVE_CONFIG,
        PAS_DIAGNOSE_ENCOUNTER_REF_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_pas_diagnose_tillaegskode",
        "arc.ifdb_pas_diagnose_tillaegskode",
        "IFDB.PAS_DIAGNOSE_TILLAEGSKODE",
        PAS_DIAGNOSE_TILLAEGSKODE_ARCHIVE_CONFIG,
        PAS_DIAGNOSE_TILLAEGSKODE_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_pas_diagnose_henvisning_ref",
        "arc.ifdb_pas_diagnose_henvisning_ref",
        "IFDB.PAS_DIAGNOSE_HENVISNING_REF",
        PAS_DIAGNOSE_HENVISNING_REF_ARCHIVE_CONFIG,
        PAS_DIAGNOSE_HENVISNING_REF_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_administrative_procedure",
        "arc.ifdb_administrative_procedure",
        "IFDB.ADMINISTRATIVE_PROCEDURE",
        ADMINISTRATIVE_PROCEDURE_ARCHIVE_CONFIG,
        ADMINISTRATIVE_PROCEDURE_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_adm_procedure_suppl_codes",
        "arc.ifdb_adm_procedure_suppl_codes",
        "IFDB.ADM_PROCEDURE_SUPPL_CODES",
        ADM_PROCEDURE_SUPPL_CODES_ARCHIVE_CONFIG,
        ADM_PROCEDURE_SUPPL_CODES_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_ris_ydelse",
        "arc.ifdb_ris_ydelse",
        "IFDB.RIS_YDELSE",
        RIS_YDELSE_ARCHIVE_CONFIG,
        RIS_YDELSE_EXTRACT_CONFIG,
    ),
    # ServiceRequest (henvisning side)
    (
        "arc_ifdb_henvisning",
        "arc.ifdb_henvisning",
        "IFDB.HENVISNING",
        HENVISNING_ARCHIVE_CONFIG,
        HENVISNING_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_henvisning_historik",
        "arc.ifdb_henvisning_historik",
        # The bound column OPDATERET_TID lives on HENVISNING, so the join is projected.
        "(SELECT hist.HENVISNING_ID, hist.ORDNING, h.OPDATERET_TID "
        "FROM IFDB.HENVISNING_HISTORIK hist "
        "INNER JOIN IFDB.HENVISNING h ON h.OBJEKT_ID = hist.HENVISNING_ID) hh",
        HENVISNING_HISTORIK_ARCHIVE_CONFIG,
        HENVISNING_HISTORIK_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_referralinformation",
        "arc.ifdb_referralinformation",
        "IFDB.REFERRALINFORMATION",
        REFERRALINFORMATION_ARCHIVE_CONFIG,
        REFERRALINFORMATION_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_aktivitetsresultat",
        "arc.ifdb_aktivitetsresultat",
        "IFDB.AKTIVITETSRESULTAT",
        AKTIVITETSRESULTAT_ARCHIVE_CONFIG,
        AKTIVITETSRESULTAT_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_aktivitetsudfoerelse",
        "arc.ifdb_aktivitetsudfoerelse",
        "IFDB.AKTIVITETSUDFOERELSE",
        AKTIVITETSUDFOERELSE_ARCHIVE_CONFIG,
        AKTIVITETSUDFOERELSE_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_eventmarker",
        "arc.ifdb_eventmarker",
        "IFDB.EVENTMARKER",
        EVENTMARKER_ARCHIVE_CONFIG,
        EVENTMARKER_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_aktivitetsudfoerelse_speciale",
        "arc.ifdb_aktivitetsudfoerelse_speciale",
        "IFDB.AKTIVITETSUDFOERELSE_SPECIALE",
        AKTIVITETSUDFOERELSE_SPECIALE_ARCHIVE_CONFIG,
        AKTIVITETSUDFOERELSE_SPECIALE_EXTRACT_CONFIG,
    ),
    # BOM_IFDB (Appointment-familien + Location_SOR). Ingen af tabellerne har
    # delete detection i det daglige flow (join-delta/delta-slices), saa den
    # ugentlige reconciliation her ER mekanismen, der goer fjernede raekker
    # synlige (vanished_not_marked_deleted), og dqa_arc_remediation
    # er den, der pensionerer dem. Noeglerne er Oracle NUMBER uden _ID-suffix,
    # derfor eksplicit normalize_columns.
    (
        "arc_bom_ifdb_aftale",
        "arc.bom_ifdb_aftale",
        "BOM_IFDB.AFTALE",
        BOM_IFDB_AFTALE_ARCHIVE_CONFIG,
        BOM_IFDB_AFTALE_EXTRACT_CONFIG,
        ["OID"],
    ),
    (
        "arc_bom_ifdb_ressource",
        "arc.bom_ifdb_ressource",
        "BOM_IFDB.RESSOURCE",
        BOM_IFDB_RESSOURCE_ARCHIVE_CONFIG,
        BOM_IFDB_RESSOURCE_EXTRACT_CONFIG,
        ["RESSOURCEOID"],
    ),
    (
        "arc_bom_ifdb_aftaleressourcedeltager",
        "arc.bom_ifdb_aftaleressourcedeltager",
        "BOM_IFDB.AFTALERESSOURCEDELTAGER",
        BOM_IFDB_AFTALERESSOURCEDELTAGER_ARCHIVE_CONFIG,
        BOM_IFDB_AFTALERESSOURCEDELTAGER_EXTRACT_CONFIG,
        ["OID"],
    ),
    (
        "arc_bom_ifdb_patientinfo",
        "arc.bom_ifdb_patientinfo",
        "BOM_IFDB.PATIENTINFO",
        BOM_IFDB_PATIENTINFO_ARCHIVE_CONFIG,
        BOM_IFDB_PATIENTINFO_EXTRACT_CONFIG,
        ["PATIENTINFOOID"],
    ),
    (
        "arc_bom_ifdb_orgenhed_sor",
        "arc.bom_ifdb_orgenhed_sor",
        "(SELECT oe.OID, se.SORKODE FROM BOM_IFDB.ORGENHED oe "
        "INNER JOIN BOM_IFDB.SORENHED se ON se.OID = oe.SORENHEDOID) org",
        BOM_IFDB_ORGENHED_SOR_ARCHIVE_CONFIG,
        BOM_IFDB_ORGENHED_SOR_EXTRACT_CONFIG,
        ["OID"],
    ),
    # Senge og kapacitet
    (
        "arc_ifdb_sengeenhed",
        "arc.ifdb_sengeenhed",
        "IFDB.SENGEENHED",
        SENGEENHED_ARCHIVE_CONFIG,
        SENGEENHED_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_sengeenhed_disponible",
        "arc.ifdb_sengeenhed_disponible",
        "IFDB.SENGEENHED_DISPONIBLE",
        SENGEENHED_DISPONIBLE_ARCHIVE_CONFIG,
        SENGEENHED_DISPONIBLE_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_sengeenhed_normerede",
        "arc.ifdb_sengeenhed_normerede",
        "IFDB.SENGEENHED_NORMEREDE",
        SENGEENHED_NORMEREDE_ARCHIVE_CONFIG,
        SENGEENHED_NORMEREDE_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_encounter_bed_space_history",
        "arc.ifdb_encounter_bed_space_history",
        # Samme join som extractet, så DQA afstemmer mod netop de rækker
        # delta-vinduet kan levere — ikke mod hele kildetabellen.
        "(SELECT b.OBJECT_ID, b.PERIOD_START_REGISTRATION, "
        "e.IFDB_MODIFICATION_DATETIME "
        "FROM IFDB.ENCOUNTER_BED_SPACE_HISTORY b "
        "INNER JOIN IFDB.ENCOUNTER e ON e.OBJECT_ID = b.OBJECT_ID) ebsh",
        ENCOUNTER_BED_SPACE_HISTORY_ARCHIVE_CONFIG,
        ENCOUNTER_BED_SPACE_HISTORY_EXTRACT_CONFIG,
    ),
    (
        "arc_ifdb_absence",
        "arc.ifdb_absence",
        "IFDB.ABSENCE",
        ABSENCE_ARCHIVE_CONFIG,
        ABSENCE_EXTRACT_CONFIG,
    ),
]

ARC_SUBJECTS: list[DqaSubject] = [
    build_arc_subject(
        IFDB_ARC_SOURCE, *spec, arc_asset=_ARC_ASSET_BY_EXT[f"ext_{spec[4].target_table}"]
    )
    for spec in _ARC
]
