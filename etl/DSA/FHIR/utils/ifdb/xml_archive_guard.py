# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Guards shared by the readers of unpacked XML in the archive.

With the read switch on ``archive``, a FHIR builder fails when a row's unpack is
missing or stale. Only a parent marked ``NOT_STORED`` is parsed by the reader.
"""

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from core.dfm_config import RunModeConfig

GUARD_SAMPLE_SIZE = 5
_DEFAULT_DELTA_COLUMN = "dw_timestamp_update"


class XmlArchiveNotReadyError(RuntimeError):
    """Raised when a parent row's XML is not (or no longer) unpacked in the archive."""


def same_timestamp(header_value: Any, parent_value: Any) -> bool:
    """True when the header's copied parent timestamp equals the parent's own.

    Both come from DATETIME2 columns and normally arrive as ``datetime``; a
    string on either side (driver differences) is compared as a parsed value.
    """
    if header_value is None or parent_value is None:
        return False
    if header_value == parent_value:
        return True
    try:
        left = (
            header_value
            if isinstance(header_value, datetime)
            else datetime.fromisoformat(str(header_value))
        )
        right = (
            parent_value
            if isinstance(parent_value, datetime)
            else datetime.fromisoformat(str(parent_value))
        )
    except ValueError:
        return False
    return left.replace(tzinfo=None) == right.replace(tzinfo=None)


def sample_ids(objekt_ids: Sequence[Any]) -> str:
    """The first few ids, comma-separated, for an error or log message."""
    return ", ".join(str(objekt_id) for objekt_id in objekt_ids[:GUARD_SAMPLE_SIZE])


def raise_not_ready(
    entity: str, header_table: str, unpack_asset: str, kind: str, objekt_ids: Sequence[Any]
) -> None:
    """Fail the run: ``objekt_ids`` have ``kind`` (missing/stale/...) in ``header_table``."""
    raise XmlArchiveNotReadyError(
        f"{len(objekt_ids)} {entity} row(s) have {kind} in {header_table} "
        f"(e.g. OBJEKT_ID {sample_ids(objekt_ids)}). "
        f"Materialize {unpack_asset} first, then rerun."
    )


def require_current_headers(
    rows: Sequence[Mapping[str, Any]],
    unpacked: Mapping[Any, Sequence[Any]],
    entity: str,
    header_table: str,
    unpack_asset: str,
) -> None:
    """Fail the run unless every row has a header copied from its current parent stamp.

    ``unpacked`` maps ``OBJEKT_ID`` to the codec's stored rows, header first.
    """
    missing = [row.get("OBJEKT_ID") for row in rows if row.get("OBJEKT_ID") not in unpacked]
    if missing:
        raise_not_ready(entity, header_table, unpack_asset, "no unpacked XML header", missing)
    stale = [
        row.get("OBJEKT_ID")
        for row in rows
        if not same_timestamp(
            unpacked[row.get("OBJEKT_ID")][0].get("SRC_DW_TIMESTAMP_UPDATE"),
            row.get("dw_timestamp_update"),
        )
    ]
    if stale:
        raise_not_ready(entity, header_table, unpack_asset, "a stale unpacked XML header", stale)


def xml_unpack_bound(
    dfm: Any,
    config: RunModeConfig,
    checkpoint: tuple[str, str],
    unpack_asset: str,
    entity: str,
    read_archive: bool,
) -> str | None:
    """Upper delta bound from the XML unpack checkpoint; None when no cap applies.

    The cap applies to delta runs on the archive's own delta column while the builder
    reads the archive. Other modes (period, ids, full_load) and a ``delta_column``
    override are guarded per row by the archive loader instead. With no unpack
    checkpoint nothing is unpacked, so a delta run fails rather than reading rows it
    cannot build.
    """
    if not read_archive or config.mode != "delta":
        return None
    if (config.delta_column or _DEFAULT_DELTA_COLUMN).lower() != _DEFAULT_DELTA_COLUMN:
        return None
    bound = dfm.get_checkpoint(*checkpoint)
    if bound is None:
        raise RuntimeError(
            f"{unpack_asset} has no checkpoint ({'.'.join(checkpoint)}): "
            f"no {entity} XML is unpacked yet. Materialize it before this asset."
        )
    return bound


def earliest_checkpoint(first: str | None, second: str | None) -> str | None:
    """The earlier of two checkpoint strings, compared as timestamps (None only if both are)."""
    if first is None or second is None:
        return first if second is None else second
    return first if datetime.fromisoformat(first) <= datetime.fromisoformat(second) else second


def capped_read_bound(
    started_at: str | None, unpack_bound: str | None, current: str | None = None
) -> str | None:
    """``read_bound`` for ``advance_fhir_checkpoint``: the run's start, capped at the unpack.

    None (no cap) keeps the builder's own behaviour. A reader's checkpoint never moves
    back: when the cap lies before ``current``, ``current`` is kept.
    """
    if unpack_bound is None:
        return None
    capped = earliest_checkpoint(started_at, unpack_bound)
    if current is None or capped is None:
        return capped
    return current if datetime.fromisoformat(capped) < datetime.fromisoformat(current) else capped
