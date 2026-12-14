# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Read the unpacked RIS_YDELSE XML for the FHIR builders.

With the read switch on ``archive`` (``read_switch``), the Procedure and ServiceRequest
builders do not parse ``arc.ifdb_ris_ydelse.XML``: ``arc_ris_ydelse_xml_ifdb`` has stored
the parser's output, and
``load_ris_xml_from_archive`` hands back one ``RisYdelseXml`` per row, answering
the same parser calls with the same results (see ``ris_ydelse_codec``).

Two guards keep a builder from reading rows whose unpack is not done:

- a delta read never goes past the unpack checkpoint (``ris_xml_unpack_bound``),
  so the builder's own checkpoint never passes it either;
- every row must have a header whose copied parent timestamp equals the row's
  ``dw_timestamp_update``; a missing or stale header fails the run. Only a parent
  marked ``NOT_STORED`` is parsed here.
"""

from typing import Any

from core.dfm_config import RunModeConfig
from DSA.FHIR.utils.ifdb.xml_archive_guard import require_current_headers, xml_unpack_bound
from DSI.oracle.ifdb_xml import ris_ydelse_codec
from DSI.oracle.ifdb_xml.read_switch import DFM_SCHEMA, RIS_YDELSE
from DSI.oracle.ifdb_xml.ris_ydelse_codec import InlineRisYdelseXml, RisYdelseXml

XML_UNPACK_ASSET = "arc_ris_ydelse_xml_ifdb"
XML_UNPACK_CHECKPOINT = (DFM_SCHEMA, RIS_YDELSE)
_ENTITY = "RIS-ydelse"


def load_ris_xml_from_archive(
    rows: list[dict[str, Any]], mssql: Any
) -> list[RisYdelseXml | InlineRisYdelseXml]:
    """One record per row of ``arc.ifdb_ris_ydelse``, in row order.

    A parent whose output did not fit the columns (``NOT_STORED``) is parsed.
    """
    if not rows:
        return []
    objekt_ids = [row.get("OBJEKT_ID") for row in rows]
    with mssql.get_connection() as conn:
        unpacked = ris_ydelse_codec.load_unpacked(conn, objekt_ids)

    require_current_headers(
        rows, unpacked, _ENTITY, ris_ydelse_codec.HEADER_TABLE, XML_UNPACK_ASSET
    )
    return [
        (
            InlineRisYdelseXml(row.get("XML"))
            if unpacked[row.get("OBJEKT_ID")][0].get("PARSE_OUTCOME")
            == ris_ydelse_codec.OUTCOME_NOT_STORED
            else ris_ydelse_codec.decode(*unpacked[row.get("OBJEKT_ID")])
        )
        for row in rows
    ]


def ris_xml_unpack_bound(dfm: Any, config: RunModeConfig, read_archive: bool = True) -> str | None:
    """``xml_archive_guard.xml_unpack_bound`` for the RIS XML unpack checkpoint."""
    return xml_unpack_bound(
        dfm, config, XML_UNPACK_CHECKPOINT, XML_UNPACK_ASSET, _ENTITY, read_archive
    )
