# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Checks of the dw-keys the dw-key assets set on the flat fhir tables.

dw_sk_borger_reasons (observability): why a row has ``dw_sk_Borger = -1`` -- an unknown
borger, no time, or no live version at the time. The time is read exactly as the asset
reads it (``row_time_sql``).

dw_keys_fresh_lookup: runs the asset's own lookup on every row and counts the rows whose
stored keys or ``populationsansvar`` differ from it, with the same predicate the asset
writes on. Runs after the job that sets the keys, so a violation is a change the delta
did not reach, or a dimension run from another job since then. ``extra`` counts the
differing rows per column.

params:
    dw_keys: str  -- the table's key in ``DW_KEYS_CONFIG``
"""

from __future__ import annotations

from dqa.checks.helpers import get_conn, split_table
from dqa.model import CheckOutcome
from dqa.registry import register_check
from DSA.FHIR.SqlOnFhir.DWKeys_dfm import DW_KEYS_CONFIG
from DSA.FHIR.utils.sql_on_fhir.dw_keys import (
    UNKNOWN,
    computed_apply_sql,
    differs_sql,
    row_time_sql,
)


@register_check("dw_sk_borger_reasons")
def dw_sk_borger_reasons(context, subject, spec, resources) -> CheckOutcome:
    cfg = DW_KEYS_CONFIG[spec.params["dw_keys"]]
    schema, table = split_table(subject.table)
    row_time, applies = row_time_sql(cfg, "f")
    sql = (
        "SELECT COUNT(*), "
        f"SUM(CASE WHEN f.[dw_ek_Borger] = {UNKNOWN} THEN 1 ELSE 0 END), "
        f"SUM(CASE WHEN f.[dw_ek_Borger] <> {UNKNOWN} AND row_time.t IS NULL THEN 1 ELSE 0 END), "
        f"SUM(CASE WHEN f.[dw_ek_Borger] <> {UNKNOWN} AND row_time.t IS NOT NULL "
        "THEN 1 ELSE 0 END) "
        f"FROM [{schema}].[{table}] AS f {' '.join(applies)} "
        f"CROSS APPLY (SELECT {row_time} AS t) AS row_time "
        f"WHERE f.[dw_sk_Borger] = {UNKNOWN}"
    )
    with get_conn(resources, subject.resource_key) as conn:
        cur = conn.cursor()
        cur.execute(sql)
        row = cur.fetchone()
    reasons = {
        "unknown_borger": int(row[1] or 0),
        "no_time": int(row[2] or 0),
        "no_live_version": int(row[3] or 0),
    }
    return CheckOutcome(passed=True, checked=int(row[0] or 0), extra={"reasons": reasons})


@register_check("dw_keys_fresh_lookup")
def dw_keys_fresh_lookup(context, subject, spec, resources) -> CheckOutcome:
    cfg = DW_KEYS_CONFIG[spec.params["dw_keys"]]
    schema, table = split_table(subject.table)
    differs = differs_sql(cfg, "f")
    flags = ", ".join(
        f"CASE WHEN {predicate} THEN 1 ELSE 0 END AS d{i}"
        for i, predicate in enumerate(differs.values())
    )
    # Aggregates cannot contain a subquery, and the populationsansvar predicate is one.
    source = (
        f"[{schema}].[{table}] AS f {computed_apply_sql(cfg, 'f')} "
        f"CROSS APPLY (SELECT {flags}) AS differs"
    )
    violation = " OR ".join(f"differs.d{i} = 1" for i in range(len(differs)))
    per_column = ", ".join(f"SUM(differs.d{i})" for i in range(len(differs)))
    key = (
        f"f.[{cfg.primary_keys[0]}]"
        if len(cfg.primary_keys) == 1
        else "CONCAT(" + ", N'|', ".join(f"f.[{c}]" for c in cfg.primary_keys) + ")"
    )
    with get_conn(resources, subject.resource_key) as conn:
        cur = conn.cursor()
        cur.execute(
            f"SELECT COUNT(*), SUM(CASE WHEN {violation} THEN 1 ELSE 0 END), {per_column} "
            f"FROM {source}"
        )
        row = cur.fetchone()
        violations = int(row[1] or 0)
        examples = []
        if violations:
            cur.execute(f"SELECT TOP 20 {key} FROM {source} WHERE {violation}")
            examples = [r[0] for r in cur.fetchall()]
    return CheckOutcome(
        passed=violations == 0,
        checked=int(row[0] or 0),
        violations=violations,
        examples=examples,
        extra={
            "differs": {
                column: int(count or 0) for column, count in zip(differs, row[2:], strict=True)
            }
        },
    )
