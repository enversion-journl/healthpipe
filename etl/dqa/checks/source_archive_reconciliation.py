# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""source_archive_reconciliation check: an arc.* archive matches its DFM source.

Completes the lineage <source> -> arc (MSSQL) -> downstream, for any source the
platform extracts + archives via DFM (IFDB Oracle and MySupply MSSQL today; the
other MSSQL sources use the same shared factory + ``core.archive_merge``). Which SQL
dialect the SOURCE speaks is a parameter (``dialect``); the diff itself always
runs in MSSQL against the staged key set.

It's cross-database and the archives are large (IFDB.LOCATION is ~14.4M rows at
the archive grain), so rather than pulling every key into Python it **stages**
the source keys and diffs in SQL:

1. ``SELECT <key columns> ... GROUP BY`` from the source (server-side distinct),
   streamed in 10k batches into a *global* ``##dqa_recon_<uuid>`` temp table on
   the MSSQL connection via ``bulkcopy`` (executemany fallback). For an Oracle
   source, id columns are normalized with the ETL's ``normalize_oracle_id``
   (strips the ``.0`` NUMBER artifact); other columns are stringified with
   ``str()`` -- the same form the extraction stored in the NVARCHAR archive
   column. MSSQL sources have no NUMBER artifact -> nothing normalized by
   default (``normalize_columns`` overrides either way).
2. The diff runs entirely in MSSQL (``NOT EXISTS`` / ``LEFT JOIN`` over the
   indexed composite key) -- O(batch) Python memory, no full key set in process.

The key is the archive's **merge key** and may be composite (``key_columns`` is a
list). Location's grain is ``(OBJECT_ID, PERIOD_START)``, so a single-column key
would collapse ~14.4M archived rows to ~hundreds of distinct OBJECT_IDs and miss
real gaps -- the keys must mirror ``ArchiveMergeConfig.merge_keys``.

Reports (per composite key tuple):
- ``missing_in_arc``  : key in the source but not in arc  -> the archive missed it (BAD).
- ``extra_in_arc``    : key in arc but not in the source  -> the source hard-deleted it.
    * marked deleted (dw_is_deleted=1) -> expected (archive retired it).
    * NOT marked        -> the archive didn't soft-delete a vanished row (BAD).

A **global** ``##temp`` table (uuid-suffixed, sof_utils pattern) is used so that
``bulkcopy()`` -- which opens its own internal connection for the TDS bulk insert
-- can see it; a session ``#temp`` is invisible to that second connection. The
CREATE is committed before the first ``bulkcopy`` so its connection isn't blocked
by the schema lock. The table auto-drops when the staging connection closes.

params:
    source_table:       str         -- source table, e.g. "IFDB.LOCATION"
    key_columns:        list[str]   -- merge key, same names on both sides,
                                       e.g. ["OBJECT_ID", "PERIOD_START"]
    dialect:            str         -- SQL dialect of the SOURCE: "oracle" (default)
                                       or "mssql". Drives the flow-start bound
                                       expression and the default key normalization.
    source_resource:    str         -- Dagster resource key of the SOURCE connection
                                       (default "ifdb_oracle"). Must also be listed
                                       in the CheckSpecification's ``requires``.
    normalize_columns:  list[str]   -- subset of key_columns to run through
                                       normalize_oracle_id. Default: for "oracle",
                                       the columns whose name ends in "_ID"; for
                                       "mssql", none.
    source_filter:      str | None  -- optional source-side WHERE
    deleted_column:     str | None  -- arc "removed from source" marker, e.g. "dw_is_deleted"
    flow_start_bound_column: str | None -- source upper-bound column (e.g.
                                       "IFDB_MODIFICATION_DATETIME"). When set, the
                                       MISSING direction only counts source keys
                                       whose upper-bound column is <= the last DFM
                                       flow-start, mirroring the delta extract --
                                       so rows that arrived after the last archive
                                       run aren't false gaps. Opt-in (delta tables
                                       only); leave unset for full-load sources.
    flow_start_state:   list[str]   -- the ``meta.DFMState`` row the flow-start
                                       checkpoint lives in, as [schema_name,
                                       table_name] -- i.e. the extract config's
                                       ``flow_start_from``, or, for an extract
                                       without a ceiling, its ``checkpoint_from``.
                                       Default ["dfm", "ifdb_flow_start"] (IFDB).
    flow_start_lookback_days: int   -- move the bound back by this many days
                                       (default 0). For an extract without a
                                       flow-start ceiling that re-reads its last
                                       ``lookback_days`` every run: a row inside
                                       that window is picked up by the next delta,
                                       so only an older one is a gap. A NULL bound
                                       value is never read by the delta, so it
                                       counts as missing whatever its age.
    capture_remediation: bool       -- when True and the subject has a ReplaySpec,
                                       enqueue the vanished_not_marked_deleted keys
                                       and, when the ReplaySpec names an ext asset,
                                       the missing_in_arc and
                                       present_but_marked_deleted keys, each under
                                       its own reference_column, to
                                       dqa.RemediationQueue for dqa_arc_remediation.
                                       A kind found 0 times clears its overflow
                                       marker.
    flag_present_but_marked_deleted: bool
                                    -- count arc keys that are soft-deleted but
                                       present in the source
                                       (present_but_marked_deleted) as violations.
                                       Only for an archive whose flag nothing but
                                       remediation sets; a source with its own
                                       delete flag keeps such rows.
    source_base_table:  str | None  -- the plain source table behind a derived
                                       ``source_table``; the queue's ``target``.
    missing_only:       bool        -- skip the EXTRA/vanished direction. For a
                                       caller whose source is bounded (e.g. one
                                       backfill window) while arc is not: every
                                       arc key outside the bound would count as
                                       extra, and the full-arc anti-join would be
                                       paid for a number nobody can use.

The flow-start bound applies to MISSING only. The EXTRA/vanished direction always
compares arc against the FULL live source key set -- otherwise a key still present
in the source but modified after flow-start would be a false "vanished".

requires: the ``source_resource`` key, e.g. ("ifdb_oracle",)
"""

from __future__ import annotations

import time
import uuid

from core.dfm_manager import SCHEMA_TO_TARGET_TYPE, DfmManager
from dqa.checks.helpers import COLLATE_DB_DEFAULT, get_conn, split_table
from dqa.model import CheckOutcome
from dqa.registry import register_check
from DSA.FHIR.utils.ifdb.transforms import normalize_oracle_id

# Keep batches <= 10k: mssql-python's bulkcopy() is known to wedge on ~15-20k rows
# (see DSA/FHIR/utils/sql_on_fhir/sof_utils.py).
_BATCH = 10_000
_BULK_TIMEOUT = 600  # seconds per bulkcopy call

_DIALECTS = ("oracle", "mssql")


def _stage_ddl(stage: str, kcols: list[str]) -> str:
    """``CREATE TABLE`` for ``##dqa_recon``. Collation is pinned at DDL.

    DATABASE_DEFAULT is correct because this runs on ``mssql_target_staging``
    (same DB as ``arc.*`` and ``dqa.RemediationQueue``). Pinning the key
    columns -- not the join / MERGE predicate -- keeps ``IX_dqa_recon``
    sargable. ``within_bound`` is INT; COLLATE is illegal on non-character types.
    """
    keys = ", ".join(f"[{kc}] NVARCHAR(255){COLLATE_DB_DEFAULT} NULL" for kc in kcols)
    return f"CREATE TABLE {stage} ({keys}, [within_bound] INT NULL)"


def _read_flow_start(cur, schema_name: str, table_name: str) -> str | None:
    """The checkpoint the bound is read from, in meta.DFMState (staging scope).

    ``(schema_name, table_name)`` is the extract config's ``flow_start_from`` (the
    row the DFM delta extract reads for its upper bound) or its ``checkpoint_from``
    (the row its delta window starts from). Degrades to None (unbounded) if the
    table/row is absent, never raising.
    """
    try:
        cur.execute(
            f"SELECT checkpoint_value FROM {DfmManager.STATE_TABLE} "
            "WHERE scope = 'staging' AND target_type = ? "
            "AND schema_name = ? AND table_name = ?",
            (SCHEMA_TO_TARGET_TYPE[schema_name], schema_name, table_name),
        )
        row = cur.fetchone()
        return row[0] if row and row[0] else None
    except Exception:  # noqa: BLE001 -- degrade to unbounded
        return None


def _bound_literal(dialect: str, flow_start: str, lookback_days: int = 0) -> str:
    """The flow-start timestamp less ``lookback_days``, as a SOURCE-dialect datetime literal.

    Fractional seconds are stripped ('YYYY-MM-DD HH:MM:SS'), matching how the DFM
    extracts normalize checkpoints before comparing.
    """
    fs_norm = flow_start.split(".")[0].strip()
    days = int(lookback_days)
    if dialect == "oracle":
        literal = f"TO_DATE('{fs_norm}', 'YYYY-MM-DD HH24:MI:SS')"
        return f"({literal} - {days})" if days else literal
    literal = f"CONVERT(DATETIME2, '{fs_norm}', 120)"  # mssql, ODBC canonical format
    return f"DATEADD(day, -{days}, {literal})" if days else literal


def _bound_text(fs_col: str, flow_start: str, lookback_days: int) -> str:
    """The bound as logged and stored in ``dqa.Results``."""
    shift = f" - {lookback_days} days" if lookback_days else ""
    return f"{fs_col} <= {flow_start}{shift}"


def key_normalize_flags(p: dict) -> list[bool]:
    """Per key column, whether its source value is run through ``normalize_oracle_id``."""
    key_cols = list(p["key_columns"])
    if "normalize_columns" in p:
        norm = set(p["normalize_columns"] or [])
    elif p.get("dialect", "oracle") == "oracle":
        # Oracle NUMBER ids come back as floats -> strip the ".0" artifact.
        norm = {c for c in key_cols if c.upper().endswith("_ID")}
    else:
        norm = set()  # mssql sources have no NUMBER artifact
    return [c in norm for c in key_cols]


def stringify_key(value, normalize: bool):
    """Canonicalize one source key value to the string the archive stored.

    Normalized columns get ``normalize_oracle_id`` (strips the stray ``.0`` Oracle
    NUMBER artifact, mirroring the ETL). Everything else is ``str()`` -- e.g. an
    Oracle DATE comes back as a datetime whose ``str()`` is
    ``YYYY-MM-DD HH:MM:SS``, exactly what the extraction wrote into the archive's
    NVARCHAR column.
    """
    if value is None:
        return None
    if normalize:
        return normalize_oracle_id(value)
    return str(value)


@register_check("source_archive_reconciliation")
def source_archive_reconciliation(context, subject, spec, resources) -> CheckOutcome:
    p = spec.params
    dialect = p.get("dialect", "oracle")
    if dialect not in _DIALECTS:
        raise ValueError(
            f"source_archive_reconciliation on {subject.table}: unknown dialect {dialect!r}; "
            f"expected one of {_DIALECTS}."
        )
    source_resource = p.get("source_resource", "ifdb_oracle")
    fs_schema, fs_table = p.get("flow_start_state", ["dfm", "ifdb_flow_start"])

    schema, table = split_table(subject.table)
    arc = f"[{schema}].[{table}]"
    key_cols = list(p["key_columns"])
    n = len(key_cols)
    norm_flags = key_normalize_flags(p)
    deleted_column = p.get("deleted_column")
    deleted_expr = (
        f"MAX(CASE WHEN CAST([{deleted_column}] AS NVARCHAR(10)) = '1' THEN 1 ELSE 0 END)"
        if deleted_column
        else "0"
    )

    kcols = [f"k{i}" for i in range(n)]  # staging temp column names
    fs_col = p.get("flow_start_bound_column")  # opt-in source upper-bound column
    lookback_days = int(p.get("flow_start_lookback_days") or 0)
    stage = f"##dqa_recon_{uuid.uuid4().hex}"

    with get_conn(resources, subject.resource_key) as conn:
        cur = conn.cursor()

        # Optional flow-start upper bound (mirrors the DFM delta extract). The
        # archive only holds rows whose upper-bound column is <= the last flow-start;
        # without this, live source rows newer than the last archive run look like
        # gaps. Staged per key as ``within_bound`` and applied to MISSING only --
        # the EXTRA/vanished direction ignores it (else a key still in the source
        # but modified after flow-start would be a false "vanished").
        within_expr = "1"
        flow_start = None
        if fs_col:
            flow_start = _read_flow_start(cur, fs_schema, fs_table)
            if flow_start:
                within_expr = (
                    f"MAX(CASE WHEN ({fs_col} <= "
                    f"{_bound_literal(dialect, flow_start, lookback_days)} "
                    f"OR {fs_col} IS NULL) THEN 1 ELSE 0 END)"
                )
            else:
                context.log.warning(
                    f"source_archive_reconciliation: flow_start_bound_column set but no "
                    f"meta.DFMState row for ({fs_schema}, {fs_table}); "
                    f"reconciling unbounded."
                )

        osql = (
            f"SELECT {', '.join(key_cols)}, {within_expr} AS within_bound FROM {p['source_table']}"
        )
        if p.get("source_filter"):
            osql += f" WHERE {p['source_filter']}"
        osql += f" GROUP BY {', '.join(key_cols)}"

        cols = kcols + ["within_bound"]
        cur.execute(_stage_ddl(stage, kcols))
        # Release the schema lock before bulkcopy()'s own connection reads the
        # staging metadata, else that connection blocks indefinitely.
        conn.commit()

        used_bulkcopy = hasattr(cur, "bulkcopy")
        bulkcopy_disabled = False
        insert_sql = (
            f"INSERT INTO {stage} ({', '.join(f'[{c}]' for c in cols)}) "
            f"VALUES ({', '.join(['?'] * (n + 1))})"
        )

        loaded = skipped_null = 0
        with getattr(resources, source_resource).get_connection() as sconn:
            scur = sconn.cursor()
            scur.execute(osql)
            while True:
                rows = scur.fetchmany(_BATCH)
                if not rows:
                    break
                batch = []
                for r in rows:
                    vals = tuple(stringify_key(r[i], norm_flags[i]) for i in range(n))
                    if any(v is None for v in vals):
                        skipped_null += 1
                        continue
                    batch.append(vals + (int(r[n] or 0),))
                if not batch:
                    continue
                if used_bulkcopy and not bulkcopy_disabled:
                    try:
                        cur.bulkcopy(
                            stage,
                            batch,
                            batch_size=0,
                            timeout=_BULK_TIMEOUT,
                            table_lock=True,
                            column_mappings=cols,
                        )
                    except Exception as exc:  # noqa: BLE001
                        bulkcopy_disabled = True
                        context.log.warning(
                            f"bulkcopy into {stage} failed ({exc}); falling back to executemany"
                        )
                        cur.executemany(insert_sql, batch)
                else:
                    cur.executemany(insert_sql, batch)
                loaded += len(batch)

        strategy = "bulkcopy" if used_bulkcopy and not bulkcopy_disabled else "executemany"
        bound = (
            f"bounded {_bound_text(fs_col, flow_start, lookback_days)}"
            if (fs_col and flow_start)
            else "unbounded"
        )
        context.log.info(
            f"source_archive_reconciliation: staged {loaded} source keys via {strategy} "
            f"({skipped_null} skipped for NULL key part) from {p['source_table']} "
            f"[{dialect}, {bound}]"
        )
        cur.execute(
            f"CREATE CLUSTERED INDEX IX_dqa_recon ON {stage} "
            f"({', '.join(f'[{kc}]' for kc in kcols)})"
        )
        # COMMIT the staging work (executemany-fallback INSERTs + the index DDL)
        # BEFORE anything reads the temp from ANOTHER session. Autocommit is off, so
        # the CREATE INDEX otherwise holds its Sch-M lock until this transaction
        # ends -- and the capture below opens its OWN connection to read the temp,
        # which would block on that lock FOREVER (no lock timeout). Same reasoning
        # as the commit after CREATE TABLE above.
        conn.commit()
        context.log.info(
            f"source_archive_reconciliation: staging indexed; diffing against {arc} "
            f"(full key-set anti-joins -- can take a while on large archives)..."
        )
        t0 = time.perf_counter()

        # ---- set-logic in MSSQL over the composite key ----
        # src dedups keys; within_bound=1 if ANY row of the key is within the bound.
        src = (
            f"(SELECT {', '.join(kcols)}, MAX([within_bound]) AS within_bound FROM {stage} "
            f"GROUP BY {', '.join(kcols)}) s"
        )
        join_a_s = " AND ".join(f"a.[{key_cols[i]}] = s.{kcols[i]}" for i in range(n))
        join_s_ak = " AND ".join(f"s.{kcols[i]} = ak.{kcols[i]}" for i in range(n))
        arc_keys = (
            f"(SELECT {', '.join(f'[{key_cols[i]}] AS {kcols[i]}' for i in range(n))}, "
            f"{deleted_expr} AS d FROM {arc} "
            f"WHERE {' AND '.join(f'[{c}] IS NOT NULL' for c in key_cols)} "
            f"GROUP BY {', '.join(f'[{c}]' for c in key_cols)}) ak"
        )

        cur.execute(
            f"SELECT COUNT(*), SUM(CASE WHEN within_bound = 1 THEN 1 ELSE 0 END) FROM {src}"
        )
        source_count, within_count = (int(v or 0) for v in cur.fetchone())

        # MISSING: within-bound source keys absent from arc (the archive gap).
        missing_pred = f"s.within_bound = 1 AND NOT EXISTS (SELECT 1 FROM {arc} a WHERE {join_a_s})"
        cur.execute(f"SELECT COUNT(*) FROM {src} WHERE {missing_pred}")
        missing = int(cur.fetchone()[0] or 0)

        # EXTRA/vanished: arc keys absent from the FULL live source (bound ignored).
        flag_marked = bool(p.get("flag_present_but_marked_deleted"))
        vanished_pred = f"s.{kcols[0]} IS NULL AND ak.d = 0"
        deleted_pred = f"s.{kcols[0]} IS NOT NULL AND ak.d = 1"
        present_but_marked_deleted = 0
        if p.get("missing_only"):
            arc_total, extra, stale = -1, 0, 0
        else:
            deleted_sum = (
                f", SUM(CASE WHEN {deleted_pred} THEN 1 ELSE 0 END)" if flag_marked else ""
            )
            cur.execute(
                f"SELECT COUNT(*), "
                f"SUM(CASE WHEN s.{kcols[0]} IS NULL THEN 1 ELSE 0 END), "
                f"SUM(CASE WHEN {vanished_pred} THEN 1 ELSE 0 END){deleted_sum} "
                f"FROM {arc_keys} LEFT JOIN {src} ON {join_s_ak}"
            )
            counts = [int(v or 0) for v in cur.fetchone()]
            arc_total, extra, stale = counts[:3]
            if flag_marked:
                present_but_marked_deleted = counts[3]
        extra_part = (
            "extra direction skipped (missing_only)"
            if p.get("missing_only")
            else f"arc={arc_total}, extra_in_arc={extra} (vanished_not_marked_deleted={stale}), "
            f"present_but_marked_deleted="
            f"{present_but_marked_deleted if flag_marked else 'not checked'}"
        )
        context.log.info(
            f"source_archive_reconciliation: diff done in {time.perf_counter() - t0:.1f}s -- "
            f"source={source_count} (within bound: {within_count}), "
            f"missing_in_arc={missing}, {extra_part}"
        )

        examples = []
        if missing:
            cur.execute(
                f"SELECT TOP 15 {', '.join('s.' + kc for kc in kcols)} FROM {src} "
                f"WHERE {missing_pred}"
            )
            examples += [
                {"kind": "missing_in_arc", "key": " | ".join(str(c) for c in row)}
                for row in cur.fetchall()
            ]
        if stale:
            cur.execute(
                f"SELECT TOP 15 {', '.join('ak.' + kc for kc in kcols)} "
                f"FROM {arc_keys} LEFT JOIN {src} ON {join_s_ak} "
                f"WHERE {vanished_pred}"
            )
            examples += [
                {"kind": "vanished_not_marked_deleted", "key": " | ".join(str(c) for c in row)}
                for row in cur.fetchall()
            ]
        if present_but_marked_deleted:
            cur.execute(
                f"SELECT TOP 15 {', '.join('ak.' + kc for kc in kcols)} "
                f"FROM {arc_keys} LEFT JOIN {src} ON {join_s_ak} "
                f"WHERE {deleted_pred}"
            )
            examples += [
                {"kind": "present_but_marked_deleted", "key": " | ".join(str(c) for c in row)}
                for row in cur.fetchall()
            ]

        # Enqueue the gap keys for dqa_arc_remediation. Must run while the ##staging
        # temp is still alive (global temps are visible to the capture's own
        # connection; the commit above released this session's locks on it, so that
        # read cannot block). Missing and soft-deleted keys only when the extract can
        # replay them; a full-load table heals on its next load.
        if p.get("capture_remediation") and subject.replay is not None:
            from dqa.remediation.capture import (
                REF_ARC_MISSING,
                REF_ARC_PRESENT_BUT_MARKED_DELETED,
                REF_ARC_VANISHED,
                arc_key_sql,
                capture_source_archive_reconciliation_gaps,
                clear_overflow_marker,
            )

            joined = f"FROM {arc_keys} LEFT JOIN {src} ON {join_s_ak}"
            arc_key = arc_key_sql([f"ak.{kc}" for kc in kcols])
            if source_count == 0 and stale:
                context.log.warning(
                    f"source_archive_reconciliation: the source staged 0 keys; not "
                    f"capturing {stale} vanished keys for soft-delete."
                )
                stale_to_capture = 0
            else:
                stale_to_capture = stale
            # Per kind: (reference_column, count found or None when not counted, count to
            # capture, gap source, key expression). A kind found 0 times clears its marker.
            gaps = [
                (
                    REF_ARC_VANISHED,
                    None if p.get("missing_only") else stale,
                    stale_to_capture,
                    f"{joined} WHERE {vanished_pred}",
                    arc_key,
                )
            ]
            if subject.replay.ext_asset:
                gaps += [
                    (
                        REF_ARC_MISSING,
                        missing,
                        missing,
                        f"FROM {src} WHERE {missing_pred}",
                        arc_key_sql([f"s.{kc}" for kc in kcols]),
                    ),
                    (
                        REF_ARC_PRESENT_BUT_MARKED_DELETED,
                        present_but_marked_deleted if flag_marked else None,
                        present_but_marked_deleted,
                        f"{joined} WHERE {deleted_pred}",
                        arc_key,
                    ),
                ]
            for reference_column, found, count, gap_source, key_expr in gaps:
                try:
                    if found == 0:
                        clear_overflow_marker(subject, resources, reference_column)
                    elif count:
                        context.log.info(
                            f"source_archive_reconciliation: capturing {count} "
                            f"{reference_column} keys to dqa.RemediationQueue for "
                            f"{subject.replay.entity}..."
                        )
                        capture_source_archive_reconciliation_gaps(
                            context,
                            subject,
                            resources,
                            gap_source=gap_source,
                            key_expr=key_expr,
                            target=p.get("source_base_table") or p["source_table"],
                            reference_column=reference_column,
                        )
                except Exception as exc:  # never let capture fail the check
                    context.log.warning(
                        f"DQA source_archive_reconciliation capture failed (non-fatal): {exc}"
                    )

        # Best-effort drop; the global temp also auto-drops when *conn* closes.
        try:
            cur.execute(f"IF OBJECT_ID('tempdb..{stage}') IS NOT NULL DROP TABLE {stage}")
        except Exception:  # noqa: BLE001
            pass

    bounded = bool(fs_col and flow_start)
    violations = missing + stale + present_but_marked_deleted
    return CheckOutcome(
        passed=violations == 0,
        checked=within_count if bounded else source_count,
        violations=violations,
        examples=examples,
        extra={
            "source_table": p["source_table"],
            "dialect": dialect,
            "key_columns": ",".join(key_cols),
            "source_count": source_count,
            "within_flow_start": within_count if bounded else source_count,
            "flow_start_bound": (
                _bound_text(fs_col, flow_start, lookback_days)
                if fs_col and flow_start
                else "unbounded"
            ),
            "arc_total": arc_total,
            "missing_in_arc": missing,
            "extra_in_arc": extra,
            "vanished_not_marked_deleted": stale,
            "vanished_marked_deleted": extra - stale,
            "present_but_marked_deleted": present_but_marked_deleted,
            "source_null_keys": skipped_null,
        },
    )
