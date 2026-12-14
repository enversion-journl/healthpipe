# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Switches the FHIR builders between parsing XML and reading the unpacked archive."""

from typing import cast

import dagster as dg
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from DSI.oracle.ifdb_xml.read_switch import (
    AKTIVITETSRESULTAT,
    FAMILIES,
    READ_SCHEMA,
    RIS_YDELSE,
    history_is_unpacked,
    reads_archive,
    set_read_source,
)
from DSI.oracle.ifdb_xml.unpack_runner import PARSE_CHAIN_MAX_PARENTS

_FAMILY_BY_NAME = {
    "all": FAMILIES,
    "aktivitetsresultat": (AKTIVITETSRESULTAT,),
    "ris_ydelse": (RIS_YDELSE,),
}

_PARENT_TABLE = {
    AKTIVITETSRESULTAT: "[arc].[ifdb_aktivitetsresultat]",
    RIS_YDELSE: "[arc].[ifdb_ris_ydelse]",
}


def delta_backlog(mssql: MSSQLResource, family: str, checkpoint: str, limit: int) -> int:
    """Parents stamped after the delta checkpoint, counted up to ``limit`` + 1."""
    sql = (
        f"SELECT COUNT_BIG(*) FROM (SELECT TOP ({int(limit) + 1}) 1 AS [found] "
        f"FROM {_PARENT_TABLE[family]} WHERE [dw_timestamp_update] > ?) AS [backlog]"
    )
    with mssql.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(sql, (checkpoint,))
            return int(cursor.fetchone()[0])
        finally:
            cursor.close()


class IfdbXmlReadSourceConfig(dg.Config):
    source: str  # "archive" or "parse"; required, so an empty launch changes nothing
    family: str = "all"  # "all", "aktivitetsresultat" or "ris_ydelse"


@dg.asset(
    name="ifdb_xml_read_source",
    group_name="ifdb_xml_operations",
    compute_kind="mssql",
    description=(
        "Set where the FHIR builders get parsed IFDB XML: 'archive' (the unpacked tables) or "
        "'parse' (the XML column, the default and the way back). 'archive' is refused until "
        "the family's history is unpacked and its daily unpack has caught up. Takes effect from each builder's next run."
    ),
)
def ifdb_xml_read_source(
    context: dg.AssetExecutionContext,
    config: IfdbXmlReadSourceConfig,
    mssql_target_staging: MSSQLResource,
) -> dg.MaterializeResult:
    if config.source not in ("archive", "parse"):
        raise ValueError(f"source must be 'archive' or 'parse', not {config.source!r}")
    if config.family not in _FAMILY_BY_NAME:
        raise ValueError(f"Unknown family {config.family!r}")
    families = _FAMILY_BY_NAME[config.family]
    dfm = DfmManager(mssql_target_staging, context)
    archive = config.source == "archive"
    if archive:
        missing = [family for family in families if not history_is_unpacked(dfm, family)]
        if missing:
            raise dg.Failure(
                description=(
                    f"History is not fully unpacked for {', '.join(missing)}; the read source "
                    "is unchanged. Run ifdb_xml_history_job until it reports complete."
                )
            )
        behind = [
            family
            for family in families
            if delta_backlog(
                mssql_target_staging,
                family,
                cast("str", dfm.get_checkpoint(READ_SCHEMA, family)),
                PARSE_CHAIN_MAX_PARENTS,
            )
            > PARSE_CHAIN_MAX_PARENTS
        ]
        if behind:
            raise dg.Failure(
                description=(
                    f"The daily unpack is more than {PARSE_CHAIN_MAX_PARENTS} parents behind for "
                    f"{', '.join(behind)}; the read source is unchanged. Let the daily chain "
                    "catch up, or materialize the unpack asset, and try again."
                )
            )
    for family in families:
        set_read_source(dfm, family, archive=archive)
        context.log.info(f"{family}: FHIR builders use {config.source} from their next run")
    return dg.MaterializeResult(
        metadata={
            family: dg.MetadataValue.text("archive" if reads_archive(dfm, family) else "parse")
            for family in families
        }
    )
