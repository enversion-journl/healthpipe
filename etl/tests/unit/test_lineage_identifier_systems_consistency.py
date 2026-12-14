# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Every system='...' URI in lineage YAML must match a constant value in identifier_systems.py."""

import re
from pathlib import Path

import pytest
from utils.fhir import identifier_systems

pytestmark = pytest.mark.unit

LINEAGE_ROOT = Path(__file__).resolve().parents[2] / "data_lineage"
YAML_GLOB = "**/*.yml"

SYSTEM_URI = re.compile(r"system='([^']+)'")


def _all_lineage_ymls() -> list[Path]:
    return sorted(LINEAGE_ROOT.glob(YAML_GLOB))


def _all_identifier_uris() -> set[str]:
    """Collect every string constant value from identifier_systems.py."""
    uris: set[str] = set()
    for name in dir(identifier_systems):
        if name.startswith("SYSTEM_"):
            val = getattr(identifier_systems, name)
            if isinstance(val, str):
                uris.add(val)
    return uris


def test_system_uris_exist_in_identifier_systems():
    ymls = _all_lineage_ymls()
    assert ymls, f"No .yml files found under {LINEAGE_ROOT}"
    known_uris = _all_identifier_uris()
    found = 0
    unknown: dict[str, set[str]] = {}
    for yml_path in ymls:
        uris_in_file = set(SYSTEM_URI.findall(yml_path.read_text(encoding="utf-8")))
        found += len(uris_in_file)
        if uris_in_file - known_uris:
            unknown[str(yml_path.relative_to(LINEAGE_ROOT))] = uris_in_file - known_uris
    assert found, "no system='...' URI found in any lineage YAML — the pattern is broken"
    assert (
        not unknown
    ), f"lineage references identifier system URIs not in identifier_systems.py: {unknown}"
