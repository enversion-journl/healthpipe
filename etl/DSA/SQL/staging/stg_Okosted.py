# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging for Okosted (Omkostningssted) dimension data from codesystem tables.

Reads from codesystem.okosted_concept, _properties, _hierarchy to produce
the fields needed for dim.Okosted. No SOR mapping columns -- the cross-reference
is available via conceptmap.okosted_to_sor if needed.

Output fields:
- code: omkostningsstednummer (OKOSTED code)
- display: Omkostningsstedtekst
- parent_code: Parent OKOSTED code from hierarchy
- level: Hierarchy level (computed from hierarchy traversal depth, root=1)
- aktiv: Active status: the node's own 'aktiv' property; a node without one is active when a
  descendant's own row is active and not deleted; a gone code (no properties) is inactive
- nummer: Raw SydAX nummer from codesystem properties (None if missing)
"""

import dagster as dg
from core.resources import MSSQLResource


def _build_hierarchy_lookup(cursor) -> dict[str, str]:
    """Build child_code -> parent_code dict from codesystem.okosted_hierarchy."""
    cursor.execute("SELECT child_code, parent_code FROM [codesystem].[OkostedHierarchy]")
    return {str(row[0]).strip(): str(row[1]).strip() for row in cursor.fetchall()}


def _compute_levels(hierarchy_lookup: dict[str, str]) -> dict[str, int]:
    """Compute hierarchy depth for each code (root=1)."""
    levels: dict[str, int] = {}
    all_codes = set(hierarchy_lookup.keys()) | set(hierarchy_lookup.values())

    for code in all_codes:
        depth = 1
        current = code
        visited: set[str] = set()
        while current in hierarchy_lookup and current not in visited:
            visited.add(current)
            current = hierarchy_lookup[current]
            depth += 1
        levels[code] = depth

    return levels


_TRUE_VALUES = frozenset({"1", "true", "yes", "ja"})


def _is_true(value: str | None) -> bool:
    """Parse a codesystem boolean property value; missing or empty is False."""
    return value is not None and value.strip().lower() in _TRUE_VALUES


def _codes_with_active_descendant(
    hierarchy_lookup: dict[str, str], properties_lookup: dict[str, dict[str, str]]
) -> set[str]:
    """Codes that have a descendant whose own row is active and not deleted, at any depth."""
    reached: set[str] = set()
    for code, properties in properties_lookup.items():
        if not _is_true(properties.get("aktiv")) or _is_true(properties.get("slettet")):
            continue
        current = code
        visited = {code}
        while current in hierarchy_lookup:
            current = hierarchy_lookup[current]
            if current in visited:
                break
            visited.add(current)
            reached.add(current)
    return reached


def build_stg_entries(
    concepts: list[tuple[str, str | None]],
    hierarchy_lookup: dict[str, str],
    properties_lookup: dict[str, dict[str, str]],
) -> list[dict]:
    """Build stg_Okosted entries from concepts, hierarchy and properties lookups.

    Pure mapping, no DB access -- kept separate from the asset so it can be
    unit tested directly. `aktiv_source` says where each status came from:
    'own' (own aktiv property), 'descendants' (derived from descendants) or 'gone' (gone code).
    """
    levels = _compute_levels(hierarchy_lookup)
    with_active_descendant = _codes_with_active_descendant(hierarchy_lookup, properties_lookup)

    entries = []
    for code, display in concepts:
        display_val = display if display else None

        properties = properties_lookup.get(code, {})
        if properties.get("aktiv"):
            aktiv, aktiv_source = _is_true(properties["aktiv"]), "own"
        elif properties:
            aktiv, aktiv_source = code in with_active_descendant, "descendants"
        else:
            aktiv, aktiv_source = False, "gone"

        parent_code = hierarchy_lookup.get(code)

        entries.append(
            {
                "code": code,
                "display": display_val,
                "parent_code": parent_code,
                "level": levels.get(code, 1),
                "aktiv": aktiv,
                "aktiv_source": aktiv_source,
                "nummer": properties.get("nummer"),
            }
        )

    return entries


def _build_properties_lookup(cursor) -> dict[str, dict[str, str]]:
    """Build code -> {propertyCode: value} dict from codesystem.okosted_properties."""
    cursor.execute("SELECT code, property_code, value FROM [codesystem].[OkostedProperties]")
    lookup: dict[str, dict[str, str]] = {}
    for row in cursor.fetchall():
        code = str(row[0]).strip()
        key = str(row[1]).strip()
        value = str(row[2]).strip() if row[2] else ""
        lookup.setdefault(code, {})[key] = value
    return lookup


@dg.asset(
    name="stg_Okosted",
    deps=["cs_okosted"],
    group_name="okosted_staging",
    description=(
        "Okosted staging from codesystem tables. Reads codesystem.okosted_* "
        "to produce staging entries for the standalone dim.Okosted dimension. "
        "Status: own aktiv property; a node without one is active when a descendant's own row "
        "is active and not deleted; a gone code is inactive."
    ),
)
def stg_Okosted(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
) -> list[dict]:
    with mssql_target_staging.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute("SELECT code, display FROM [codesystem].[OkostedConcept]")
            concepts = [(str(r[0]).strip(), r[1]) for r in cursor.fetchall()]
            context.log.info(f"Loaded {len(concepts)} concepts from codesystem.okosted_concept")

            hierarchy_lookup = _build_hierarchy_lookup(cursor)
            properties_lookup = _build_properties_lookup(cursor)
        finally:
            cursor.close()

    entries = build_stg_entries(concepts, hierarchy_lookup, properties_lookup)

    aktiv_count = sum(1 for e in entries if e["aktiv"])
    derived_count = sum(1 for e in entries if e["aktiv_source"] == "descendants")
    gone_count = sum(1 for e in entries if e["aktiv_source"] == "gone")
    nummer_miss_count = sum(1 for e in entries if e["nummer"] is None)
    context.log.info(
        f"Built {len(entries)} Okosted staging entries "
        f"({aktiv_count} active, {len(entries) - aktiv_count} inactive; "
        f"{derived_count} status from descendants, {gone_count} gone codes set inactive)"
    )
    if nummer_miss_count:
        context.log.warning(
            f"{nummer_miss_count} Okosted entries are missing the 'nummer' property. "
            "Gone codes (concepts whose properties were deleted) legitimately miss it; "
            "any other miss points at a source data gap."
        )
    context.add_output_metadata(
        {
            "nummer_miss_count": nummer_miss_count,
            "aktiv_from_descendants_count": derived_count,
            "gone_code_inactive_count": gone_count,
        }
    )

    return entries
