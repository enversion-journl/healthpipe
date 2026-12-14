# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Remediation of ``source_archive_reconciliation``'s findings.

For an arc source served by remediation (``ArchiveSource.remediation``), the weekly
check captures ``vanished_not_marked_deleted`` keys to ``dqa.RemediationQueue``, and,
when the extract can replay them (not a full load), ``missing_in_arc`` and
``present_but_marked_deleted`` keys. For one entity,
this asset looks the pending keys up in the source NOW -- a chunked key lookup,
never a copy of the whole source -- and in arc, then:

- **replay**: a key in the source that is missing from arc or soft-deleted there is
  re-extracted in ids mode (ext + arc child runs, DFM checkpoint untouched); the
  archive merge's ``revive_soft_deleted`` clears the flag. A composite key is
  replayed through its first column, so every row of that value is re-merged.
  Re-checked afterwards, and parked as ``unresolvable`` after ``unresolvable_after``
  attempts.
- **soft_delete**: a key gone from the source but active in arc gets
  ``dw_is_deleted = 1``.
- A key whose state changed since the check is resolved without being touched.

Mutates arc.*. For a source with ``ArchiveSource.auto_remediation`` (MySupply) a sensor
runs every entity right after the weekly check its post-ETL sensor started; otherwise an
operator runs it, with ``dry_run=true`` first. It refuses before its first change, and
before each replay chunk, while another active run writes the entity's ext/arc assets or
remediates the same entity.
"""

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import dagster as dg
from core.active_runs import ACTIVE_RUN_STATUSES
from core.branch_postfix import get_postfixed_asset_key, get_postfixed_name
from dagster._core.storage.tags import PARENT_RUN_ID_TAG
from dqa.checks.helpers import get_conn, split_table, sql_literal
from dqa.checks.source_archive_reconciliation import key_normalize_flags, stringify_key
from dqa.config import ALL_SUBJECTS, ARC_SOURCES
from dqa.config.arc_common import ArchiveSource
from dqa.model import DqaSubject, ReplaySpec, Track
from dqa.remediation.capture import (
    REF_ARC_MISSING,
    REF_ARC_PRESENT_BUT_MARKED_DELETED,
    REF_ARC_VANISHED,
    _recon_deleted_expr,
    arc_key_sql,
    join_arc_key,
    split_arc_key,
)
from dqa.remediation.replay import _build_run_config, _launch, _resolve_job
from pydantic import Field
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

ARC_REMEDIATION_OP = "dqa_arc_remediation"
_REFS = (REF_ARC_MISSING, REF_ARC_VANISHED, REF_ARC_PRESENT_BUT_MARKED_DELETED)
_REMEDIATION_SOURCES = {s.name: s for s in ARC_SOURCES if s.remediation}
# A run does not last a day; an older active one is a dead worker's run left in STARTED.
_ACTIVE_RUN_WINDOW = timedelta(hours=24)
# A feature-branch code location postfixes asset and job names (core.branch_postfix).
_FEATURE_POSTFIX = re.compile(r"_feature[a-z0-9_]*$")


def _chunk(keys: list[str], size: int) -> list[list[str]]:
    return [keys[i : i + size] for i in range(0, len(keys), size)]


def _ids_config(filter_column: str, chunk: list[str]) -> dict:
    """One op's ids-mode config. The arc op ignores the filter, but RunModeConfig requires it."""
    return {
        "mode": "ids",
        "id_filter_column": filter_column,
        "id_filter_values": list(chunk),
        "advance_checkpoint": False,
    }


def _ids_run_config(
    job_def, ext_asset: str, arc_asset: str, filter_column: str, chunk: list[str]
) -> dict:
    """The child run config for one chunk; fails unless both ops accept the ids config."""
    rc = _build_run_config(
        job_def,
        {
            ext_asset: _ids_config(filter_column, chunk),
            arc_asset: _ids_config(filter_column, chunk),
        },
    )
    # Without the ids filter the ext op would run its default delta or full window.
    for op in (ext_asset, arc_asset):
        cfg = rc["ops"].get(op, {}).get("config", {})
        if cfg.get("mode") != "ids" or not cfg.get("id_filter_values"):
            raise dg.Failure(
                description=(
                    f"DQA arc replay: op '{op}' did not accept ids-mode config "
                    f"({cfg}); aborting to avoid a full/delta re-extract or an "
                    f"invalid run config."
                ),
            )
    return rc


@dataclass
class RemediationPlan:
    """What to do with each pending (reference_column, key)."""

    replay: list[tuple[str, str]] = field(default_factory=list)
    soft_delete: list[tuple[str, str]] = field(default_factory=list)
    resolved: list[tuple[str, str]] = field(default_factory=list)


def plan_remediation(
    pending: dict[str, list[str]], in_source: set[str], arc_deleted: dict[str, bool]
) -> RemediationPlan:
    """Decide each pending key from its state now: in the source, and absent/active/deleted in arc.

    ``arc_deleted`` maps every key present in arc to its soft-delete flag.
    """
    plan = RemediationPlan()
    for ref, keys in pending.items():
        for key in keys:
            present = key in in_source
            in_arc = key in arc_deleted
            deleted = arc_deleted.get(key, False)
            if ref == REF_ARC_VANISHED:
                target = plan.soft_delete if not present and in_arc and not deleted else None
            else:
                target = plan.replay if present and (not in_arc or deleted) else None
            (target if target is not None else plan.resolved).append((ref, key))
    return plan


class ArcRemediationConfig(dg.Config):
    entity: str = Field(
        description="Which archive to remediate: an arc subject name, e.g. "
        "arc_mysupply_statistic_invoice_line.",
    )
    replay: bool = Field(
        default=True,
        description="Re-extract keys that are in the source but missing or soft-deleted in arc.",
    )
    soft_delete: bool = Field(
        default=True,
        description="Soft-delete arc rows whose key is gone from the source.",
    )
    dry_run: bool = Field(
        default=False,
        description="Log and return the plan without changing arc or the queue.",
    )
    unresolvable_after: int = Field(
        default=3,
        description="Park a replayed key as 'unresolvable' after this many attempts.",
    )


def _subjects() -> dict[str, DqaSubject]:
    return {
        s.name: s
        for s in ALL_SUBJECTS
        if s.track is Track.ARCHIVE
        and s.source in _REMEDIATION_SOURCES
        and s.replay is not None
        and s.checks[0].params.get("deleted_column")
    }


def remediation_entities(source: str) -> list[str]:
    """The entities of one arc source that ``dqa_arc_remediation`` accepts."""
    return sorted(name for name, s in _subjects().items() if s.source == source)


def _bare_name(name: str) -> str:
    return _FEATURE_POSTFIX.sub("", name)


def _run_entity(run: dg.DagsterRun) -> object:
    ops = cast(dict, run.run_config).get("ops", {})
    return ops.get(ARC_REMEDIATION_OP, {}).get("config", {}).get("entity")


def conflicting_runs(
    runs, repository: dg.RepositoryDefinition, *, run_id: str, entity: str, assets: list[str]
) -> list[str]:
    """Ids of the active runs, in any code location, that write ``assets`` or remediate ``entity``.

    A run of a whole job counts when this repository's job of that name selects one of
    ``assets``; a subset or ad hoc run counts by its own selection. The run ``run_id``
    and the replay chunks it launched do not count.
    """
    keys = {get_postfixed_asset_key(a) for a in assets}

    def writes(job: str) -> bool:
        name = get_postfixed_name(job)
        return repository.has_job(name) and not keys.isdisjoint(
            repository.get_job(name).asset_layer.executable_asset_keys
        )

    conflicts = []
    for run in runs:
        if run_id in (run.run_id, run.tags.get(PARENT_RUN_ID_TAG)):
            continue
        job = _bare_name(run.job_name)
        if run.asset_selection is not None:
            busy = bool({_bare_name(k.path[-1]) for k in run.asset_selection} & set(assets))
        else:
            busy = writes(job)
        if busy or (job == dqa_arc_remediation_job.name and _run_entity(run) == entity):
            conflicts.append(run.run_id)
    return conflicts


def _refuse_while_busy(context, subject: DqaSubject, assets: list[str]) -> None:
    runs = context.instance.get_runs(
        filters=dg.RunsFilter(
            statuses=ACTIVE_RUN_STATUSES, created_after=datetime.now(UTC) - _ACTIVE_RUN_WINDOW
        )
    )
    busy = conflicting_runs(
        runs, context.repository_def, run_id=context.run_id, entity=subject.name, assets=assets
    )
    if busy:
        raise dg.Failure(
            description=(
                f"dqa_arc_remediation[{subject.name}]: active runs {busy} write its ext/arc "
                f"tables or remediate it. Stopping before the next change; the keys it has "
                f"not yet handled stay pending for the next run."
            ),
        )


def _in_list(keys: list[str]) -> str:
    return ", ".join(sql_literal(k) for k in keys)


def _pending(cur, subject: DqaSubject) -> dict[str, list[str]]:
    cur.execute(
        f"SELECT [reference_column], [business_key] FROM [dqa].[RemediationQueue] "
        f"WHERE [subject] = {sql_literal(subject.name)} AND [status] = 'pending' "
        f"AND [business_key] IS NOT NULL AND [reference_column] IN ({_in_list(list(_REFS))})"
    )
    pending: dict[str, list[str]] = {}
    for ref, key in cur.fetchall():
        pending.setdefault(ref, []).append(key)
    return pending


def _overflow(cur, subject: DqaSubject) -> list[str]:
    cur.execute(
        f"SELECT [reference_column] FROM [dqa].[RemediationQueue] "
        f"WHERE [subject] = {sql_literal(subject.name)} AND [status] = 'overflow' "
        f"AND [reference_column] IN ({_in_list(list(_REFS))})"
    )
    return sorted(r[0] for r in cur.fetchall())


def _first_parts(params: dict, keys: list[str]) -> list[str]:
    """The distinct first-column values of queued keys, the column the lookups and replay filter."""
    n = len(params["key_columns"])
    return sorted({split_arc_key(k, n)[0] for k in keys})


def _source_is_empty(source_cur, params: dict) -> bool:
    table = params["source_table"]
    if params["dialect"] == "oracle":
        source_cur.execute(f"SELECT 1 FROM {table} WHERE ROWNUM = 1")
    else:
        source_cur.execute(f"SELECT TOP 1 1 FROM {table}")
    return source_cur.fetchone() is None


def _in_source(source_cur, params: dict, keys: list[str], chunk: int) -> set[str]:
    """The queued keys' merge keys as the source holds them now, in the queue's string form."""
    key_columns = params["key_columns"]
    flags = key_normalize_flags(params)
    columns = ", ".join(key_columns)
    found: set[str] = set()
    for part in _chunk(_first_parts(params, keys), chunk):
        source_cur.execute(
            f"SELECT DISTINCT {columns} FROM {params['source_table']} "
            f"WHERE {key_columns[0]} IN ({_in_list(part)})"
        )
        for row in source_cur.fetchall():
            parts = [stringify_key(v, f) for v, f in zip(row, flags, strict=True)]
            # The check skips a key with a NULL part, so no queued key has one.
            if None not in parts:
                found.add(join_arc_key(parts))
    return found


def _arc_deleted(cur, subject: DqaSubject, params: dict, keys: list[str], chunk: int):
    """Every arc merge key under the queued keys' first-column values, mapped to its flag."""
    schema, table = split_table(subject.table)
    key_columns = params["key_columns"]
    columns = [f"[{c}]" for c in key_columns]
    deleted = _recon_deleted_expr(params["deleted_column"])
    state: dict[str, bool] = {}
    for part in _chunk(_first_parts(params, keys), chunk):
        cur.execute(
            f"SELECT {arc_key_sql(columns)}, MAX({deleted}) FROM [{schema}].[{table}] "
            f"WHERE {columns[0]} IN ({_in_list(part)}) GROUP BY {', '.join(columns)}"
        )
        state.update({key: bool(flag) for key, flag in cur.fetchall()})
    return state


def _soft_delete(cur, subject: DqaSubject, params: dict, keys: list[str], chunk: int) -> None:
    schema, table = split_table(subject.table)
    key_columns = params["key_columns"]
    deleted_column = params["deleted_column"]
    v_columns = ", ".join(f"k{i}" for i in range(len(key_columns)))
    match = " AND ".join(f"a.[{c}] = v.k{i}" for i, c in enumerate(key_columns))
    for part in _chunk(keys, chunk):
        values = ", ".join(
            "(" + ", ".join(sql_literal(v) for v in split_arc_key(k, len(key_columns))) + ")"
            for k in part
        )
        cur.execute(
            f"UPDATE a SET a.[{deleted_column}] = 1, "
            f"a.[dw_timestamp_update] = {WRITE_TIMESTAMP_UTC} "
            f"FROM [{schema}].[{table}] a JOIN (VALUES {values}) v({v_columns}) ON {match} "
            f"WHERE a.[{deleted_column}] = 0"
        )


def _mark(cur, subject: DqaSubject, items: list[tuple[str, str]], set_sql: str, chunk: int):
    by_ref: dict[str, list[str]] = {}
    for ref, key in items:
        by_ref.setdefault(ref, []).append(key)
    for ref, keys in by_ref.items():
        for part in _chunk(keys, chunk):
            cur.execute(
                f"UPDATE [dqa].[RemediationQueue] SET {set_sql}, "
                f"[last_attempt_at] = SYSUTCDATETIME() "
                f"WHERE [subject] = {sql_literal(subject.name)} AND [status] = 'pending' "
                f"AND [reference_column] = {sql_literal(ref)} "
                f"AND [business_key] IN ({_in_list(part)})"
            )


def _resolve(cur, subject, items, note: str, chunk: int) -> None:
    _mark(cur, subject, items, f"[status] = 'resolved', [note] = {sql_literal(note)}", chunk)


@dg.asset(
    name=ARC_REMEDIATION_OP,
    group_name="dqa_operations",
    compute_kind="python",
    required_resource_keys={
        "mssql_target_staging",
        *(s.source_resource for s in _REMEDIATION_SOURCES.values()),
    },
    description=(
        "For one arc entity, re-check the keys source_archive_reconciliation queued, "
        "replay those in the source but missing or soft-deleted in arc (ids mode, "
        "checkpoint untouched), and soft-delete those gone from the source. Mutates "
        "arc.*. Runs after a weekly check that the post-ETL sensor started, for an "
        "auto_remediation source (MySupply); otherwise an operator runs it with "
        "dry_run=true first."
    ),
)
def dqa_arc_remediation(
    context: dg.AssetExecutionContext, config: ArcRemediationConfig
) -> dg.MaterializeResult:
    subjects = _subjects()
    if config.entity not in subjects:
        raise dg.Failure(
            description=f"Unknown entity {config.entity!r}; expected one of {sorted(subjects)}."
        )
    subject = subjects[config.entity]
    source: ArchiveSource = _REMEDIATION_SOURCES[str(subject.source)]
    (spec,) = subject.checks
    params = spec.params
    replay_spec = cast(ReplaySpec, subject.replay)
    chunk = source.in_list_chunk_size
    resources = context.resources

    with get_conn(resources, subject.resource_key) as conn:
        cur = conn.cursor()
        overflow = _overflow(cur, subject)
        if overflow:
            raise dg.Failure(
                description=(
                    f"dqa_arc_remediation[{subject.name}]: the check found more keys than the "
                    f"capture guard allows for {overflow}, so the queue is incomplete. "
                    f"Investigate the gap, then rerun the entity's check with a higher "
                    f"max_keys in its run config to queue the keys."
                ),
            )
        pending = _pending(cur, subject)
        keys = sorted({k for ks in pending.values() for k in ks})
        if not keys:
            context.log.info(f"dqa_arc_remediation[{subject.name}]: nothing pending.")
            return dg.MaterializeResult(metadata={"entity": subject.name, "pending": 0})
        with getattr(resources, source.source_resource).get_connection() as source_conn:
            source_cur = source_conn.cursor()
            # An empty source would send every queued key to soft-delete.
            if _source_is_empty(source_cur, params):
                raise dg.Failure(
                    description=(
                        f"dqa_arc_remediation[{subject.name}]: {params['source_table']} has no "
                        f"rows. Refusing to act on {len(keys)} queued keys; investigate the "
                        f"source first."
                    ),
                )
            in_source = _in_source(source_cur, params, keys, chunk)
        plan = plan_remediation(pending, in_source, _arc_deleted(cur, subject, params, keys, chunk))

    counts: dict[str, Any] = {
        "entity": subject.name,
        "pending": len(keys),
        **{f"pending_{ref}": len(ks) for ref, ks in pending.items()},
        "to_replay": len(plan.replay),
        "to_soft_delete": len(plan.soft_delete),
        "resolved_unchanged": len(plan.resolved),
    }
    context.log.info(f"dqa_arc_remediation[{subject.name}] plan: {counts}")
    if config.dry_run:
        return dg.MaterializeResult(metadata={**counts, "status": "dry_run"})

    if config.replay and plan.replay and not (replay_spec.ext_asset and replay_spec.arc_asset):
        raise dg.Failure(
            description=(
                f"dqa_arc_remediation[{subject.name}]: {len(plan.replay)} keys need a replay, "
                f"but the entity's full-load extract cannot replay single keys. Let the next "
                f"load heal them, or rerun with replay=false."
            ),
        )
    replay_assets = [a for a in (replay_spec.ext_asset, replay_spec.arc_asset) if a]
    _refuse_while_busy(context, subject, replay_assets)
    with get_conn(resources, subject.resource_key) as conn:
        cur = conn.cursor()
        _resolve(cur, subject, plan.resolved, "state changed since the check", chunk)
        if config.soft_delete and plan.soft_delete:
            _soft_delete(cur, subject, params, [k for _, k in plan.soft_delete], chunk)
            _resolve(cur, subject, plan.soft_delete, "soft-deleted", chunk)
        conn.commit()

    run_ids: list[str] = []
    replayed = still_open = unresolvable = 0
    if config.replay and plan.replay:
        ext_asset = cast(str, replay_spec.ext_asset)
        arc_asset = cast(str, replay_spec.arc_asset)
        asset_keys, job_def = _resolve_job(context, [ext_asset, arc_asset])
        replay_keys = sorted({k for _, k in plan.replay})
        parts = _chunk(_first_parts(params, replay_keys), chunk)
        for i, part in enumerate(parts, start=1):
            run_config = _ids_run_config(
                job_def, ext_asset, arc_asset, replay_spec.filter_column, part
            )
            label = f"arc remediation {subject.name} chunk {i}/{len(parts)} ({len(part)} values)"
            _refuse_while_busy(context, subject, replay_assets)
            run_ids.append(_launch(context, job_def, asset_keys, run_config, label))

        with get_conn(resources, subject.resource_key) as conn:
            cur = conn.cursor()
            arc_now = _arc_deleted(cur, subject, params, replay_keys, chunk)
            done = [(r, k) for r, k in plan.replay if k in arc_now and not arc_now[k]]
            open_items = [(r, k) for r, k in plan.replay if not (k in arc_now and not arc_now[k])]
            _resolve(cur, subject, done, "replayed", chunk)
            _mark(
                cur,
                subject,
                open_items,
                "[attempts] = [attempts] + 1, "
                "[note] = 'still missing or deleted in arc after replay'",
                chunk,
            )
            cur.execute(
                f"UPDATE [dqa].[RemediationQueue] SET [status] = 'unresolvable', "
                f"[note] = 'unresolvable after ' + CAST([attempts] AS NVARCHAR(10)) + ' replays' "
                f"WHERE [subject] = {sql_literal(subject.name)} AND [status] = 'pending' "
                f"AND [reference_column] IN ({_in_list(list(_REFS))}) "
                f"AND [attempts] >= {int(config.unresolvable_after)}"
            )
            unresolvable = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            conn.commit()
        replayed, still_open = len(done), len(open_items)

    return dg.MaterializeResult(
        metadata={
            **counts,
            "soft_deleted": len(plan.soft_delete) if config.soft_delete else 0,
            "replayed": replayed,
            "still_open": still_open,
            "unresolvable": unresolvable,
            "run_ids": run_ids,
        }
    )


dqa_arc_remediation_job = dg.define_asset_job(
    name="dqa_arc_remediation_job",
    selection=dg.AssetSelection.assets(ARC_REMEDIATION_OP),
    description=(
        "Replay and soft-delete the arc keys source_archive_reconciliation queued, one "
        "entity per run: after a weekly check that the post-ETL sensor started, for an "
        "auto_remediation source (MySupply); otherwise operator-triggered."
    ),
    tags={"domain": "dqa", "dqa_track": "arc"},
)
