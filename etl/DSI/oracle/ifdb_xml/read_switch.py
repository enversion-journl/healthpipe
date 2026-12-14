# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The switch that decides where the FHIR builders get their parsed XML.

One row per XML family in ``meta.DFMState`` (scope ``ifdb_xml_read``): value ``1``
(mode ``archive``) makes the builders read the unpacked archive tables; ``0`` (mode
``parse``) or no row makes them parse the XML column. A builder reads it once per run.
The asset ``ifdb_xml_read_source`` sets it, and refuses ``archive`` until the family's
history is unpacked.

The archive rows carry no version of the code that produced them: after a change of
the parser or the derivation code, set the switch to ``parse``, unpack again, then
switch back.
"""

from typing import Any

READ_SCOPE = "ifdb_xml_read"
# Schema ``dfm``, not ``arc``: a running ``arc`` target counts as an archive MERGE in
# flight and would hold back every FHIR reader's safe read point.
DFM_SCHEMA = "dfm"
READ_SCHEMA = DFM_SCHEMA
AKTIVITETSRESULTAT = "ifdb_aktivitetsresultat_xml"
RIS_YDELSE = "ifdb_ris_ydelse_xml"
FAMILIES = (AKTIVITETSRESULTAT, RIS_YDELSE)

_ARCHIVE_VALUE = "1"
_PARSE_VALUE = "0"


def reads_archive(dfm: Any, family: str) -> bool:
    """True when the family's FHIR builders read the unpacked archive."""
    return dfm.get_checkpoint(READ_SCHEMA, family, scope=READ_SCOPE) == _ARCHIVE_VALUE


def set_read_source(dfm: Any, family: str, *, archive: bool) -> None:
    dfm.set_checkpoint(
        READ_SCHEMA,
        family,
        value=_ARCHIVE_VALUE if archive else _PARSE_VALUE,
        mode="archive" if archive else "parse",
        scope=READ_SCOPE,
    )


def history_is_unpacked(dfm: Any, family: str) -> bool:
    """True when every parent up to the family's delta checkpoint is unpacked."""
    if dfm.get_checkpoint(READ_SCHEMA, family) is None:
        return False
    history_end = dfm.get_checkpoint(READ_SCHEMA, f"{family}_history_end")
    if history_end is None:
        return True  # A full-load unpack: the delta checkpoint covers everything.
    return dfm.get_checkpoint(READ_SCHEMA, f"{family}_history") == history_end
