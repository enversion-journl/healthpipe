# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Helpers for building Postgres index names from FHIR identifier systems."""

import re


def sanitize_system_for_identifier(identifier_system: str) -> str:
    """Sanitize an identifier system URI into a safe SQL identifier fragment.

    Replaces any non-alphanumeric character with ``_`` so the result is safe
    to embed in a Postgres index name without quoting.
    """
    return re.sub(r"[^A-Za-z0-9]+", "_", identifier_system).strip("_")


def generated_unique_index_name(resource_type: str, identifier_system: str) -> str:
    """Unique index name for a spec without an override; can be longer than 63 characters."""
    return f"idx_{resource_type.lower()}_{sanitize_system_for_identifier(identifier_system)}_uniq"
