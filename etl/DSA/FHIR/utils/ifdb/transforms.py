# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
IFDB transform functions for converting Oracle IFDB data to FHIR resources.

Keep this module to IFDB-wide source normalization and shared IFDB transforms.
Helpers that only make sense inside one asset pipeline should stay with that
asset or move to a narrowly named module such as ``xml_aktivitetsresultat.py``.
"""

import re
from datetime import date, datetime, time
from typing import Any

import dagster as dg
from utils.business_time import DW_TIMEZONE

_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
_COMPACT_DATETIME_FORMATS = {8: "%Y%m%d", 12: "%Y%m%d%H%M", 14: "%Y%m%d%H%M%S"}


def normalize_oracle_id(value: Any) -> str | None:
    """Stringify an Oracle identifier without a stray ``.0`` suffix.

    Oracle NUMBER columns come back as Python ``float`` via ``oracledb``;
    plain ``str(1.0)`` yields ``"1.0"`` which breaks identifier-based
    FHIR reference resolution downstream.  Integer-valued floats are
    normalised to their ``int`` form, and string values with a trailing
    ``.0`` over a digit-only body are stripped likewise.
    """
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    s = str(value)
    if s.endswith(".0") and s[:-2].lstrip("-").isdigit():
        return s[:-2]
    return s


def is_true_flag(value: Any) -> bool:
    """Interpret IFDB source flag values robustly.

    Handles bool, int, float, and string representations including float-strings
    like "1.0" that arise when Oracle NUMBER(1) values are stored as NVARCHAR
    in the DWH archive.
    """
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, int | float):
        return int(value) == 1
    if isinstance(value, str):
        stripped = value.strip().lower()
        if stripped in {"1", "true", "t", "yes", "y"}:
            return True
        try:
            return int(float(stripped)) == 1
        except (ValueError, OverflowError):
            return False
    return False


def source_deleted_to_int(value: Any) -> int:
    """Convert IFDB deleted/source removal flags to integer 0/1."""
    if value is None:
        return 0
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, int | float):
        return 1 if int(value) != 0 else 0
    if isinstance(value, str):
        return 1 if value.strip().lower() in {"1", "true", "t", "yes", "y"} else 0
    return 0


def parse_clob_date(date_str: str) -> datetime | None:
    """
    Parse a CLOB date string to a datetime object (date-only, time set to midnight).

    Handles CLOB date formats:
    - "12DEC1955:00:00:00" (birth date format - extracts date part only)

    Args:
        date_str: Date string in CLOB format or standard format

    Returns:
        datetime object if parsing succeeds, None if not CLOB format

    Raises:
        ValueError: If CLOB format is detected but parsing fails
    """
    if not date_str:
        return None

    # Convert to string if not already
    date_str = str(date_str).strip()

    # Check if it matches CLOB format pattern (contains : and month names)
    if ":" in date_str and any(
        month in date_str.upper()
        for month in [
            "JAN",
            "FEB",
            "MAR",
            "APR",
            "MAY",
            "JUN",
            "JUL",
            "AUG",
            "SEP",
            "OCT",
            "NOV",
            "DEC",
        ]
    ):
        # CLOB format detected - must parse successfully or raise error
        try:
            # Extract date part before the colon (DDMONYYYY)
            date_part = date_str.split(":")[0]
            # Parse using format DDMONYYYY
            return datetime.strptime(date_part, "%d%b%Y")
        except (ValueError, IndexError) as e:
            # Format was detected as CLOB but parsing failed - raise error
            raise ValueError(f"Failed to parse CLOB date format '{date_str}': {e}") from e

    # Not CLOB format - return None (caller should try standard parsing)
    return None


def parse_clob_datetime(date_str: str) -> datetime | None:
    """
    Parse a CLOB datetime string to a datetime object (includes time components).

    Handles CLOB datetime formats:
    - "16MAY2025:11:39:05" (DDMONYYYY:HH24:MI:SS)
    - "20MAY2025:17:00:05.000000" (DDMONYYYY:HH24:MI:SS.FF6)

    Args:
        date_str: Datetime string in CLOB format or standard format

    Returns:
        datetime object if parsing succeeds, None if not CLOB format

    Raises:
        ValueError: If CLOB format is detected but parsing fails
    """
    if not date_str:
        return None

    # Convert to string if not already
    date_str = str(date_str).strip()

    # Check if it matches CLOB format pattern (contains : and month names)
    if ":" in date_str and any(
        month in date_str.upper()
        for month in [
            "JAN",
            "FEB",
            "MAR",
            "APR",
            "MAY",
            "JUN",
            "JUL",
            "AUG",
            "SEP",
            "OCT",
            "NOV",
            "DEC",
        ]
    ):
        # CLOB format detected - must parse successfully or raise error
        try:
            # Try format with microseconds first (DDMONYYYY:HH24:MI:SS.FF6)
            if "." in date_str:
                return datetime.strptime(date_str, "%d%b%Y:%H:%M:%S.%f")
            else:
                # Format without microseconds (DDMONYYYY:HH24:MI:SS)
                return datetime.strptime(date_str, "%d%b%Y:%H:%M:%S")
        except ValueError as e:
            # Format was detected as CLOB but parsing failed - raise error
            raise ValueError(f"Failed to parse CLOB datetime format '{date_str}': {e}") from e

    # Not CLOB format - return None (caller should try standard parsing)
    return None


def _parse_ifdb_timestamp(value: Any) -> datetime | date | None:
    """A pure date as ``date``, else an aware ``datetime``; a value FHIR cannot carry is logged."""
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        return value
    else:
        text = str(value).strip()
        if not text:
            return None
        try:
            if _ISO_DATE.fullmatch(text):
                return date.fromisoformat(text)
            parsed = parse_clob_datetime(text) or datetime.fromisoformat(text)
        except ValueError:
            dg.get_dagster_logger().warning(
                f"IFDB timestamp {text!r} is neither CLOB nor ISO 8601; the value is left empty"
            )
            return None
    aware = parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=DW_TIMEZONE)
    offset = aware.utcoffset()
    # Before 1894 Europe/Copenhagen is local mean time (+00:53:28); FHIR offsets are hh:mm.
    if offset is not None and offset.total_seconds() % 60:
        dg.get_dagster_logger().warning(
            f"IFDB timestamp {value!r} has UTC offset {offset}, which FHIR cannot express; "
            "the value is left empty"
        )
        return None
    return aware


def ifdb_datetime_to_fhir(value: Any) -> str | None:
    """An IFDB timestamp as a FHIR ``dateTime`` string with its Danish offset.

    IFDB sends Danish wall-clock time without an offset, as an Oracle ``datetime``, CLOB text
    (``16MAY2025:11:39:05``) or ISO text with ``T`` or a space. The result keeps the wall-clock
    time and adds the Europe/Copenhagen offset: ``2025-01-15T08:30:00+01:00``,
    ``2025-07-01T08:30:00+02:00``. Midnight is a time like any other (``T00:00:00+01:00``);
    only a value without a time (``date``, ``2025-01-15``) stays a date.

    When summer time ends, 02:00-02:59 occurs twice; it gets the first occurrence's offset,
    ``+02:00``. When summer time starts, 02:00-02:59 does not exist; it gets the winter offset,
    ``+01:00``, which is the same instant as 03:00-03:59 summer time. A value that already
    carries an offset keeps it. Text that does not parse, and a value whose offset is not whole
    minutes (Danish local mean time before 1894), is logged and returns None.
    """
    parsed = _parse_ifdb_timestamp(value)
    return parsed.isoformat() if parsed is not None else None


def parse_ifdb_datetime(value: Any) -> datetime | None:
    """An IFDB timestamp as an aware Danish ``datetime``; a pure date becomes midnight.

    Same rules as ``ifdb_datetime_to_fhir``.
    """
    parsed = _parse_ifdb_timestamp(value)
    if parsed is None or isinstance(parsed, datetime):
        return parsed
    return datetime.combine(parsed, time(), tzinfo=DW_TIMEZONE)


def parse_xml_compact_datetime_safe(value: Any) -> str | None:
    """A RIS_YDELSE.XML timestamp as a FHIR ``dateTime`` string, as ``ifdb_datetime_to_fhir``.

    The XML carries Danish wall-clock time as digits, ``YYYYMMDDHHMM[SS]`` or the date alone
    (``YYYYMMDD``); any other form goes to ``ifdb_datetime_to_fhir`` as it is.
    """
    if not value:
        return None
    s = str(value).strip()
    compact_format = _COMPACT_DATETIME_FORMATS.get(len(s)) if s.isdigit() else None
    if compact_format is None:
        return ifdb_datetime_to_fhir(value)
    try:
        parsed = datetime.strptime(s, compact_format)
    except ValueError:
        dg.get_dagster_logger().warning(
            f"Compact XML datetime {s!r} is not a valid {compact_format}; the value is left empty"
        )
        return None
    return ifdb_datetime_to_fhir(parsed.date() if len(s) == 8 else parsed)


def to_fhir_instant(value: Any) -> str | None:
    """An IFDB timestamp as a FHIR ``instant``; a pure date becomes midnight Danish time."""
    parsed = parse_ifdb_datetime(value)
    return parsed.isoformat() if parsed is not None else None


def build_performer_dict(row_dict: dict[str, Any]) -> list[dict]:
    """Build Observation/Procedure performer list with Practitioner and/or Organization refs.

    Shared across Observation and Procedure Aktivitetsresultat builders.
    """
    from utils.fhir.identifier_systems import SYSTEM_IFDB_STAFF, SYSTEM_SOR

    performers: list[dict] = []

    sor_code = row_dict.get("UDFOERT_ADMENHED_SORCODE")
    if sor_code and str(sor_code).strip():
        org_ref: dict[str, Any] = {"type": "Organization"}
        org_name = row_dict.get("UDFOERT_ADMENHED_NAVN")
        if org_name:
            org_ref["display"] = str(org_name)
        org_ref["identifier"] = {
            "system": SYSTEM_SOR,
            "value": str(sor_code).strip(),
        }
        performers.append(org_ref)

    pers_id = row_dict.get("UDFOERT_PERSID")
    pers_id_norm = normalize_oracle_id(pers_id)
    pers_navn = row_dict.get("UDFOERT_PERSNAVN")
    if pers_id_norm or pers_navn:
        pract_ref: dict[str, Any] = {"type": "Practitioner"}
        if pers_navn:
            pract_ref["display"] = str(pers_navn)
        if pers_id_norm:
            pract_ref["identifier"] = {
                "system": SYSTEM_IFDB_STAFF,
                "value": pers_id_norm,
            }
        performers.append(pract_ref)

    return performers


__all__ = [
    "build_performer_dict",
    "ifdb_datetime_to_fhir",
    "is_true_flag",
    "normalize_oracle_id",
    "parse_clob_datetime",
    "parse_ifdb_datetime",
    "source_deleted_to_int",
    "to_fhir_instant",
]
