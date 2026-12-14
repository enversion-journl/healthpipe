# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""sof_view_reconciliation: the flat ``fhir.*`` table holds exactly the keys of its SoF view.

The SoF load only adds and updates rows, so a child row that disappears from its
resource (a removed location period, a removed recipient) stays live in the flat
table unless the view's config reconciles it, and a row lost by a failed load is
never re-read. ``fhir_server_reconciliation`` sees neither: it compares resource
ids, and the parent is still there.

The comparison covers resources the SoF asset has finished: ``ts`` before the
view's checkpoint in ``meta.DFMState``. Resources with ``ts`` at or after the
checkpoint, read after the comparison, are left out on both sides; a parent the
SoF load merges while the check runs has changed before that read.
Keys are prepared and matched as the SoF load prepares and matches them.

Reports:

- ``missing_in_flat``      : view keys with no live flat row (VIOLATION).
- ``stale_in_flat``        : live flat rows whose key the view does not have (VIOLATION),
                             split into
  - ``stale_parent_deleted`` : the resource is gone from Aidbox; dqa_fhir_server_cleanup
                               retires these rows.
  - ``stale_child_gone``     : the resource exists but no longer carries the row; a
                               reload retires it only where the view's config sets
                               ``child_grain_reconcile``.

params:
    view:  str  -- key into ``SOF_RESOURCE_CONFIGS``; its ``mssql_table`` must be the
                   subject's table.

requires: ("fhir_database",)
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

from core.dfm_manager import DfmManager
from dqa.checks.fhir_server import (
    bulk_load,
    drop_stage,
    not_deleted_pred,
    stage_fhir_server_ids,
    stage_ids,
)
from dqa.checks.helpers import get_conn, split_table
from dqa.model import CheckOutcome
from dqa.registry import register_check
from DSA.FHIR.utils.sql_on_fhir.sof_utils import (
    SOF_RESOURCE_CONFIGS,
    SofRowPreparer,
    build_sof_extract_query,
    build_sof_key_match_sql,
    build_sof_stage_ddl,
    pinned_cursor_tuple_fraction,
    sof_checkpoint_resource,
)

_BATCH = 10_000
# Above this many distinct stale parents, stage every Aidbox id instead of probing.
_PARENT_PROBE_LIMIT = 100_000
_EXAMPLES = 15
_DELETED_COLUMN = "dw_is_deleted"


def _view_columns(fhir_database, view_name: str) -> list[str]:
    with fhir_database.get_connection() as pg, pg.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'sof' AND table_name = %s",
            [view_name],
        )
        return [row[0] for row in cur.fetchall()]


def _existing_ids(fhir_database, resource_table: str, ids: list[str]) -> list[str]:
    found: list[str] = []
    with fhir_database.get_connection() as pg, pg.cursor() as cur:
        for start in range(0, len(ids), _BATCH):
            cur.execute(
                f"SELECT id FROM {resource_table} WHERE id = ANY(%s)",
                [ids[start : start + _BATCH]],
            )
            found.extend(str(row[0]) for row in cur.fetchall())
    return found


def _failed(note: str, **extra: Any) -> CheckOutcome:
    return CheckOutcome(passed=False, checked=-1, violations=0, extra={**extra, "note": note})


@register_check("sof_view_reconciliation")
def sof_view_reconciliation(context, subject, spec, resources) -> CheckOutcome:
    view = spec.params["view"]
    cfg = SOF_RESOURCE_CONFIGS[view]
    if f"fhir.{cfg['mssql_table']}" != subject.table:
        raise ValueError(
            f"sof_view_reconciliation: view {view!r} loads fhir.{cfg['mssql_table']}, "
            f"not the subject's table {subject.table}"
        )
    schema, table = split_table(subject.table)
    flat = f"[{schema}].[{table}]"
    resource_table = cfg["resource_table"]
    idc = cfg["id_column"]
    pks = list(cfg["primary_keys"])
    match = build_sof_key_match_sql(
        pks, cfg.get("exact_match_keys"), target_alias="f", source_alias="v"
    )
    nd = not_deleted_pred(_DELETED_COLUMN, "f")
    fhir_database = resources.fhir_database

    checkpoint_name = sof_checkpoint_resource(view)
    checkpoint = DfmManager(getattr(resources, subject.resource_key), context).get_checkpoint(
        "fhir", checkpoint_name
    )
    meta: dict[str, Any] = {"view": f"sof.{cfg['view_name']}", "checkpoint": checkpoint}
    if not checkpoint:
        return _failed(
            f"no meta.DFMState checkpoint fhir.{checkpoint_name}; the SoF asset has not "
            "completed a run, so there is nothing to compare against",
            **meta,
        )

    view_columns = _view_columns(fhir_database, cfg["view_name"])
    if not view_columns:
        raise ValueError(f"sof_view_reconciliation: view sof.{cfg['view_name']} does not exist")
    key_columns = list(dict.fromkeys([*pks, idc]))
    read_columns = key_columns + ([_DELETED_COLUMN] if _DELETED_COLUMN in view_columns else [])
    deleted_index = read_columns.index(_DELETED_COLUMN) if _DELETED_COLUMN in read_columns else None
    preparer = SofRowPreparer(
        read_columns,
        cfg["mssql_table"],
        cfg,
        null_sentinel_columns=cfg.get("null_sentinel_columns"),
        normalized_datetime_columns=cfg.get("normalized_datetime_columns"),
    )
    sql, params = build_sof_extract_query(
        cfg["view_name"], resource_table, idc, partition_end=checkpoint, columns=read_columns
    )

    def _view_batches() -> Iterator[list[tuple]]:
        with (
            fhir_database.get_connection() as pg,
            pinned_cursor_tuple_fraction(pg, context),
            pg.cursor(name=f"dqa_sof_keys_{uuid.uuid4().hex}") as pgcur,
        ):
            pgcur.execute(sql, params)
            while rows := pgcur.fetchmany(_BATCH):
                prepared = (preparer(row) for row in rows)
                yield [
                    r[: len(key_columns)]
                    for r in prepared
                    if deleted_index is None or r[deleted_index] != 1
                ]

    suffix = uuid.uuid4().hex
    view_stage = f"##dqa_sof_keys_{suffix}"
    stages: list[str] = []
    with get_conn(resources, subject.resource_key) as conn:
        cur = conn.cursor()
        try:
            cur.execute(build_sof_stage_ddl(cur, table, view_stage, key_columns))
            stages.append(view_stage)
            view_keys = bulk_load(conn, cur, view_stage, key_columns, _view_batches())
            if preparer.unparseable_count:
                context.log.warning(
                    f"sof_view_reconciliation: {preparer.unparseable_count:,} view row(s) had "
                    f"an unparseable value in {preparer.normalized_columns}. Samples: "
                    f"{preparer.unparseable_samples}"
                )
            cur.execute(
                f"CREATE CLUSTERED INDEX IX_dqa_sof_keys ON {view_stage} "
                f"({', '.join(f'[{c}]' for c in pks)})"
            )
            meta["view_keys"] = view_keys

            def _live_rows_before_checkpoint() -> tuple[str, int]:
                stage, recent = stage_fhir_server_ids(
                    conn, cur, fhir_database, resource_table, since=checkpoint
                )
                stages.append(stage)
                meta["recent_parents_excluded"] = recent
                cur.execute(
                    f"SELECT COUNT(*) FROM {flat} f WHERE {nd} "
                    f"AND NOT EXISTS (SELECT 1 FROM {stage} x WHERE x.id = f.[{idc}])"
                )
                return stage, int(cur.fetchone()[0] or 0)

            if view_keys == 0:
                _, active = _live_rows_before_checkpoint()
                if active:
                    return _failed(
                        f"sof.{cfg['view_name']} returned no keys while {flat} has {active:,} "
                        "live rows before the checkpoint; diff skipped -- investigate the view "
                        "and the Aidbox connection",
                        **meta,
                    )

            stale_stage = f"##dqa_sof_stale_{suffix}"
            select_keys = ", ".join(f"f.[{c}]" for c in key_columns)
            cur.execute(
                f"SELECT {select_keys} INTO {stale_stage} FROM {flat} f "
                f"WHERE {nd} AND NOT EXISTS (SELECT 1 FROM {view_stage} v WHERE {match})"
            )
            stages.append(stale_stage)
            missing_stage = f"##dqa_sof_missing_{suffix}"
            view_cols = ", ".join(f"v.[{c}]" for c in key_columns)
            cur.execute(
                f"SELECT DISTINCT {view_cols} INTO {missing_stage} FROM {view_stage} v "
                f"WHERE NOT EXISTS (SELECT 1 FROM {flat} f WHERE {nd} AND {match})"
            )
            stages.append(missing_stage)

            recent_stage, active = _live_rows_before_checkpoint()
            meta["active_in_flat"] = active
            context.log.info(
                f"sof_view_reconciliation: staged {view_keys:,} sof.{cfg['view_name']} keys "
                f"before {checkpoint}; {meta['recent_parents_excluded']:,} {resource_table} "
                "resources changed since"
            )
            for stage in (stale_stage, missing_stage):
                cur.execute(
                    f"DELETE s FROM {stage} s "
                    f"WHERE EXISTS (SELECT 1 FROM {recent_stage} x WHERE x.id = s.[{idc}])"
                )
            cur.execute(f"SELECT COUNT(*), COUNT(DISTINCT [{idc}]) FROM {stale_stage}")
            stale, stale_parents = (int(v or 0) for v in cur.fetchone())
            cur.execute(f"SELECT COUNT(*) FROM {missing_stage}")
            missing = int(cur.fetchone()[0] or 0)

            stale_child_gone = 0
            if stale:
                if stale_parents <= _PARENT_PROBE_LIMIT:
                    cur.execute(f"SELECT DISTINCT [{idc}] FROM {stale_stage}")
                    parent_ids = [str(row[0]) for row in cur.fetchall()]
                    existing = _existing_ids(fhir_database, resource_table, parent_ids)
                    live_stage, _ = stage_ids(conn, cur, [[(i,) for i in existing]])
                    meta["parent_probe"] = "stale parents"
                else:
                    live_stage, _ = stage_fhir_server_ids(conn, cur, fhir_database, resource_table)
                    meta["parent_probe"] = "all ids"
                stages.append(live_stage)
                cur.execute(
                    f"SELECT COUNT(*) FROM {stale_stage} s "
                    f"WHERE EXISTS (SELECT 1 FROM {live_stage} l WHERE l.id = s.[{idc}])"
                )
                stale_child_gone = int(cur.fetchone()[0] or 0)

            examples: list[dict[str, Any]] = []
            for kind, stage, count in (
                ("stale_in_flat", stale_stage, stale),
                ("missing_in_flat", missing_stage, missing),
            ):
                if count:
                    cur.execute(
                        f"SELECT TOP {_EXAMPLES} {', '.join(f'[{c}]' for c in key_columns)} "
                        f"FROM {stage}"
                    )
                    examples += [
                        {"kind": kind, "key": dict(zip(key_columns, row, strict=True))}
                        for row in cur.fetchall()
                    ]
        finally:
            for stage in stages:
                drop_stage(cur, stage)

    meta |= {
        "stale_in_flat": stale,
        "stale_parent_deleted": stale - stale_child_gone,
        "stale_child_gone": stale_child_gone,
        "missing_in_flat": missing,
    }
    return CheckOutcome(
        passed=stale + missing == 0,
        checked=active,
        violations=stale + missing,
        examples=examples,
        extra=meta,
    )
