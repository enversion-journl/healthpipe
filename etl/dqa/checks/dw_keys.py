# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Checks of the dw-keys the dw-key assets set on the flat fhir tables, and of the borger keys
the borger-key assets set on the DWH tables.

dw_sk_borger_reasons (observability): why a row has ``dw_sk_Borger = -1`` -- an unknown
borger, no time, or no live version at the time. The time is read exactly as the asset
reads it.

dw_keys_fresh_lookup: runs the asset's own lookup on every row and counts the rows whose
stored keys or ``populationsansvar`` differ from it, with the same predicate the asset
writes on. Runs after the job that sets the keys, so a violation is a change the delta
did not reach, a dimension run from another job since then, or a row a publish job that
runs alongside has changed but not yet given its keys. ``extra`` counts the differing rows
per column.

params (one of):
    dw_keys: str      -- the fhir table's key in ``DW_KEYS_CONFIG``
    borger_keys: str  -- the DWH table's key in ``BORGER_KEYS_CONFIG``
"""

from __future__ import annotations

from dataclasses import dataclass

from dqa.checks.helpers import get_conn, split_table
from dqa.model import CheckOutcome
from dqa.registry import register_check
from DSA.FHIR.SqlOnFhir.DWKeys_dfm import DW_KEYS_CONFIG
from DSA.FHIR.utils.sql_on_fhir import dw_keys as fhir_dw_keys
from DSA.SQL.borger_keys import engine as borger_keys
from DSA.SQL.borger_keys.config import BORGER_KEYS_CONFIG

UNKNOWN = fhir_dw_keys.UNKNOWN


@dataclass(frozen=True)
class _Lookup:
    """The asset's lookup for the row ``f``, as the checks need it."""

    # Per reason a row has dw_sk_Borger = -1, the predicate on ``f``.
    reasons: dict[str, str]
    # APPLY blocks the reason predicates read from.
    reason_applies: str
    computed_apply: str
    differs: dict[str, str]
    # The row's identity, for the examples.
    key: str


def _lookup(subject, spec) -> _Lookup:
    if "borger_keys" in spec.params:
        dwh = BORGER_KEYS_CONFIG[spec.params["borger_keys"]]
        return _Lookup(
            reasons=borger_keys.reasons_sql(dwh, "f"),
            reason_applies="",
            computed_apply=borger_keys.computed_apply_sql(dwh, "f"),
            differs=borger_keys.differs_sql("f"),
            key=f"f.[{subject.identity_column}]",
        )
    cfg = DW_KEYS_CONFIG[spec.params["dw_keys"]]
    row_time, applies = fhir_dw_keys.row_time_sql(cfg, "f")
    known = f"f.[dw_ek_Borger] <> {UNKNOWN}"
    return _Lookup(
        reasons={
            "unknown_borger": f"f.[dw_ek_Borger] = {UNKNOWN}",
            "no_time": f"{known} AND row_time.t IS NULL",
            "no_live_version": f"{known} AND row_time.t IS NOT NULL",
        },
        reason_applies=f"{' '.join(applies)} CROSS APPLY (SELECT {row_time} AS t) AS row_time",
        computed_apply=fhir_dw_keys.computed_apply_sql(cfg, "f"),
        differs=fhir_dw_keys.differs_sql(cfg, "f"),
        key=(
            f"f.[{cfg.primary_keys[0]}]"
            if len(cfg.primary_keys) == 1
            else "CONCAT(" + ", N'|', ".join(f"f.[{c}]" for c in cfg.primary_keys) + ")"
        ),
    )


@register_check("dw_sk_borger_reasons")
def dw_sk_borger_reasons(context, subject, spec, resources) -> CheckOutcome:
    lookup = _lookup(subject, spec)
    schema, table = split_table(subject.table)
    counts = ", ".join(
        f"SUM(CASE WHEN {predicate} THEN 1 ELSE 0 END)" for predicate in lookup.reasons.values()
    )
    sql = (
        f"SELECT COUNT(*), {counts} "
        f"FROM [{schema}].[{table}] AS f {lookup.reason_applies} "
        f"WHERE f.[dw_sk_Borger] = {UNKNOWN}"
    )
    with get_conn(resources, subject.resource_key) as conn:
        cur = conn.cursor()
        cur.execute(sql)
        row = cur.fetchone()
    reasons = {
        reason: int(count or 0) for reason, count in zip(lookup.reasons, row[1:], strict=True)
    }
    return CheckOutcome(passed=True, checked=int(row[0] or 0), extra={"reasons": reasons})


@register_check("dw_keys_fresh_lookup")
def dw_keys_fresh_lookup(context, subject, spec, resources) -> CheckOutcome:
    lookup = _lookup(subject, spec)
    schema, table = split_table(subject.table)
    differs = lookup.differs
    flags = ", ".join(
        f"CASE WHEN {predicate} THEN 1 ELSE 0 END AS d{i}"
        for i, predicate in enumerate(differs.values())
    )
    # Aggregates cannot contain a subquery, and the populationsansvar predicate is one.
    source = (
        f"[{schema}].[{table}] AS f {lookup.computed_apply} "
        f"CROSS APPLY (SELECT {flags}) AS differs"
    )
    violation = " OR ".join(f"differs.d{i} = 1" for i in range(len(differs)))
    per_column = ", ".join(f"SUM(differs.d{i})" for i in range(len(differs)))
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
            cur.execute(f"SELECT TOP 20 {lookup.key} FROM {source} WHERE {violation}")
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
