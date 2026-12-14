# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DQA subject configs."""

from dqa.config.arc_mysupply_subjects import MYSUPPLY_ARC_SOURCE, MYSUPPLY_ARC_SUBJECTS
from dqa.config.arc_subjects import ARC_SUBJECTS, IFDB_ARC_SOURCE
from dqa.config.dwh_borger_keys_subjects import DWH_BORGER_KEYS_SUBJECTS
from dqa.config.dwh_subjects import DWH_SUBJECTS
from dqa.config.fhir_dw_keys_subjects import FHIR_DW_KEYS_SUBJECTS
from dqa.config.fhir_subjects import FHIR_SUBJECTS
from dqa.config.haiba_subjects import HAIBA_SUBJECTS
from dqa.config.udredningsret_subjects import UDREDNINGSRET_SUBJECTS

ALL_SUBJECTS = [
    *FHIR_SUBJECTS,
    *FHIR_DW_KEYS_SUBJECTS,
    *DWH_SUBJECTS,
    *DWH_BORGER_KEYS_SUBJECTS,
    *HAIBA_SUBJECTS,
    *UDREDNINGSRET_SUBJECTS,
    *ARC_SUBJECTS,
    *MYSUPPLY_ARC_SUBJECTS,
]

# Every source with arc.* subjects; each gets its own weekly job and post-ETL sensor.
ARC_SOURCES = [IFDB_ARC_SOURCE, MYSUPPLY_ARC_SOURCE]

__all__ = [
    "ALL_SUBJECTS",
    "ARC_SOURCES",
    "ARC_SUBJECTS",
    "DWH_BORGER_KEYS_SUBJECTS",
    "DWH_SUBJECTS",
    "FHIR_DW_KEYS_SUBJECTS",
    "FHIR_SUBJECTS",
    "HAIBA_SUBJECTS",
    "MYSUPPLY_ARC_SUBJECTS",
    "UDREDNINGSRET_SUBJECTS",
]
