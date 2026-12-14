# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unfold a self-referencing dimension's parent chain into kode_niveauN / navn_niveauN columns."""

from dataclasses import dataclass

import dagster as dg
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC


@dataclass(frozen=True)
class HierarchyColumns:
    """Where a dimension keeps its parent chain and how many niveau columns it has."""

    table: str
    key_column: str
    parent_column: str
    code_column: str
    name_column: str
    depth: int
    level_column: str | None = None

    def __post_init__(self) -> None:
        if self.depth < 1:
            raise ValueError(f"{self.table}: depth must be at least 1, got {self.depth}")


def _walk_cte(hierarchy: HierarchyColumns) -> str:
    # Each path step is "/<int>", at most 12 characters.
    path_type = f"varchar({12 * (hierarchy.depth + 1)})"
    return f"""
WITH walk AS (
    SELECT
        o.{hierarchy.key_column} AS leaf_ek,
        o.{hierarchy.code_column} AS node_kode,
        o.{hierarchy.name_column} AS node_navn,
        o.{hierarchy.parent_column} AS parent_ek,
        1 AS dist,
        CAST('/' + CAST(o.{hierarchy.key_column} AS varchar(11)) + '/' AS {path_type}) AS path
    FROM {hierarchy.table} AS o
    WHERE o.{hierarchy.key_column} <> -1

    UNION ALL

    SELECT
        w.leaf_ek,
        p.{hierarchy.code_column},
        p.{hierarchy.name_column},
        p.{hierarchy.parent_column},
        w.dist + 1,
        CAST(w.path + CAST(p.{hierarchy.key_column} AS varchar(11)) + '/' AS {path_type})
    FROM walk AS w
    INNER JOIN {hierarchy.table} AS p
        ON p.{hierarchy.key_column} = w.parent_ek
    WHERE w.parent_ek IS NOT NULL
      AND w.parent_ek <> -1
      AND p.{hierarchy.key_column} <> -1
      AND w.dist < {hierarchy.depth}
      AND CHARINDEX('/' + CAST(p.{hierarchy.key_column} AS varchar(11)) + '/', w.path) = 0
)"""


def hierarchy_stats_sql(hierarchy: HierarchyColumns) -> str:
    """Count chains whose deepest node still has a parent, split by depth cap vs. earlier stop."""
    return (
        _walk_cte(hierarchy)
        + f""",
ends AS (
    SELECT
        leaf_ek,
        dist,
        parent_ek,
        ROW_NUMBER() OVER (PARTITION BY leaf_ek ORDER BY dist DESC) AS rn
    FROM walk
)
SELECT
    ISNULL(SUM(CASE
        WHEN rn = 1 AND parent_ek IS NOT NULL AND parent_ek <> -1
             AND dist >= {hierarchy.depth} THEN 1
        ELSE 0
    END), 0) AS truncated_at_cap,
    ISNULL(SUM(CASE
        WHEN rn = 1 AND parent_ek IS NOT NULL AND parent_ek <> -1
             AND dist < {hierarchy.depth} THEN 1
        ELSE 0
    END), 0) AS unresolved_before_cap,
    ISNULL(MAX(dist), 0) AS max_dist
FROM ends;
"""
    )


def hierarchy_update_sql(hierarchy: HierarchyColumns) -> str:
    """UPDATE the niveau columns (niveau1 = root) on rows whose unfolded chain changed."""
    levels = range(1, hierarchy.depth + 1)
    level_columns = [hierarchy.level_column] if hierarchy.level_column else []
    text_columns = [column for n in levels for column in (f"kode_niveau{n}", f"navn_niveau{n}")]
    pivot_level = [f"MAX(max_dist) AS {column}" for column in level_columns]
    pivot_niveau = [
        f"MAX(CASE WHEN max_dist - dist + 1 = {n} THEN node_{part} END) AS {part}_niveau{n}"
        for n in levels
        for part in ("kode", "navn")
    ]
    pivot = ",\n        ".join(pivot_level + pivot_niveau)
    set_list = ",\n    ".join(f"d.{c} = p.{c}" for c in level_columns + text_columns)

    # The databases collate case-insensitively; BIN2 makes a case-only rename count as a change.
    def compare_list(alias: str) -> str:
        return ",\n        ".join(
            [f"{alias}.{c}" for c in level_columns]
            + [f"{alias}.{c} COLLATE Latin1_General_BIN2" for c in text_columns]
        )

    target_list = compare_list("d")
    source_list = compare_list("p")
    return (
        _walk_cte(hierarchy)
        + f""",
chain AS (
    SELECT
        leaf_ek,
        node_kode,
        node_navn,
        dist,
        MAX(dist) OVER (PARTITION BY leaf_ek) AS max_dist
    FROM walk
),
pivoted AS (
    SELECT
        leaf_ek,
        {pivot}
    FROM chain
    GROUP BY leaf_ek
)
UPDATE d
SET
    {set_list},
    d.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
FROM {hierarchy.table} AS d
INNER JOIN pivoted AS p
    ON p.leaf_ek = d.{hierarchy.key_column}
WHERE EXISTS (
    SELECT
        {target_list}
    EXCEPT
    SELECT
        {source_list}
);
"""
    )


def unfold_hierarchy(cursor, hierarchy: HierarchyColumns, log) -> dict:
    """Refresh the niveau columns; raise when a chain stops before its real root."""
    cursor.execute(hierarchy_stats_sql(hierarchy))
    truncated_at_cap, unresolved_before_cap, max_dist = cursor.fetchone()
    log.info(
        f"{hierarchy.table} hierarchy: max_dist={max_dist} (cap {hierarchy.depth}), "
        f"truncated_at_cap={truncated_at_cap}, unresolved_before_cap={unresolved_before_cap}"
    )
    if truncated_at_cap or unresolved_before_cap:
        causes = []
        if truncated_at_cap:
            causes.append(
                f"{truncated_at_cap} chain(s) hit the depth cap of {hierarchy.depth} — widen the "
                f"cap and the kode_niveau/navn_niveau columns"
            )
        if unresolved_before_cap:
            causes.append(
                f"{unresolved_before_cap} chain(s) stopped before the cap — either a parent "
                f"cycle, or a {hierarchy.parent_column} pointing at a key with no "
                f"{hierarchy.table} row"
            )
        raise dg.Failure(
            description=(
                f"{hierarchy.table} hierarchy: the deepest node of some chains still has a parent, "
                f"so kode_niveau1 would name it as the root when it is not. Current max walk "
                f"is {max_dist}. " + "; ".join(causes) + "."
            ),
            metadata={
                "truncated_at_cap": truncated_at_cap,
                "unresolved_before_cap": unresolved_before_cap,
                "max_dist": max_dist,
                "cap": hierarchy.depth,
            },
        )
    cursor.execute(hierarchy_update_sql(hierarchy))
    return {
        "hierarchy_updated": cursor.rowcount,
        "hierarchy_max_dist": max_dist,
        "hierarchy_truncated_at_cap": truncated_at_cap,
        "hierarchy_unresolved_before_cap": unresolved_before_cap,
    }
