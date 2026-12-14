# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DSI Oracle source configs — IFDB, EPJI.

All IFDB extraction runs through the DFM pipeline (``ifdb_extract`` +
``ifdb_archive``). ``ifdb`` contributes no assets — only the
``TableExtractionConfig`` definitions used for on-demand Oracle lookups.
"""

from DSI.oracle.epji_archive import (
    arc_epji_shakalike,
    epji_practitioner_archive_assets,
)
from DSI.oracle.epji_extract import (
    epji_location_extract_assets,
    epji_practitioner_extract_assets,
)
from DSI.oracle.ifdb_archive import (
    ifdb_archive_assets,
)
from DSI.oracle.ifdb_extract import (
    ifdb_archive_extract_assets,
)
from DSI.oracle.ifdb_ris_ydelse_xml_archive import ifdb_ris_ydelse_xml_archive_assets
from DSI.oracle.ifdb_xml_archive import ifdb_xml_archive_assets
from DSI.oracle.ifdb_xml_read_switch_asset import ifdb_xml_read_source

all_ifdb_archive_assets = [
    *ifdb_archive_extract_assets,
    *ifdb_archive_assets,
    *ifdb_xml_archive_assets,
    ifdb_xml_read_source,
    *ifdb_ris_ydelse_xml_archive_assets,
]

all_epji_archive_assets = [
    *epji_location_extract_assets,
    arc_epji_shakalike,
    *epji_practitioner_extract_assets,
    *epji_practitioner_archive_assets,
]
