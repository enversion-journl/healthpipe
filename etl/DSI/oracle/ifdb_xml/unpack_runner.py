# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Run loop shared by the assets that unpack an archive table's XML column.

The checkpoint (DFMState ``<dfm_schema>.<dfm_table>``) is a watermark on the
PARENT's ``dw_timestamp_update``: every parent stamped after the first run's
seed and at or before it is unpacked. While the family's read switch says
``archive`` (``read_switch``), the FHIR builders cap their window at it.

- delta: parents after the checkpoint (minus ``lookback_days``), full_load: all
  parents. Both are cut into slices that never split one timestamp value, up to
  the safe read point at the run's start (held back to the start of a parent
  MERGE still in flight). The checkpoint advances after every completed slice,
  so a long backfill resumes where it stopped.
- period / ids: the selected parents only; the checkpoint never moves, because
  such a run does not cover everything below its upper bound.

A first delta run that starts at the readers' checkpoint (``seed_from``) also
records that point as ``<dfm_table>_history_end``. ``run_history_unpack`` then
unpacks the parents at or before it in bounded runs, with its own checkpoint
``<dfm_table>_history``; both live in DFMState like the delta checkpoint.

Parents are read one complete batch at a time. ``parse_batch`` unpacks a batch while
the previous one is written by ``write_batch`` in its own committed transaction
(``replace_parent_rows``), so parsing and writing overlap.
"""

import dataclasses
import multiprocessing as _mp
import os
import queue
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future, ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import dagster as dg
from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager, resolve_min_checkpoint
from core.parallel import ParallelStage, env_int
from core.resources import MSSQLResource
from DSA.FHIR.utils.dfm_query import build_fhir_archive_query, next_delta_slice_bound
from DSI.oracle.ifdb_xml.archive_sql import chunked, fetch_dicts, utf16_len
from DSI.oracle.ifdb_xml.read_switch import reads_archive
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC
from utils.sql_safety import safe_bracket_quote, safe_table_ref

# A chain's delta unpack while FHIR still parses: parents per run (about 17 minutes).
# Checked after each slice, and a slice never splits one timestamp value: parents an
# archive MERGE stamped alike are unpacked in one go, however many they are.
PARSE_CHAIN_MAX_PARENTS = env_int("IFDB_XML_UNPACK_PARSE_CHAIN_MAX_PARENTS", 2_000_000, minimum=1)
_CHAIN_JOB_PREFIXES = ("ifdb_dfm_daily_job", "ifdb_archive_job")


def available_cpus() -> int:
    """CPUs this process may use: its affinity, capped by a cgroup CPU quota if any."""
    affinity = getattr(os, "sched_getaffinity", None)  # Linux only
    cpus = len(affinity(0)) if affinity is not None else (os.cpu_count() or 1)
    try:
        quota, period = Path("/sys/fs/cgroup/cpu.max").read_text().split()
        if quota != "max":
            cpus = min(cpus, max(1, int(int(quota) / int(period))))
    except (OSError, ValueError):
        pass
    return max(1, cpus)


def history_parse_workers(configured: int) -> int:
    """Parse processes for a history run: as configured, or one less than the CPUs."""
    return configured if configured > 0 else max(1, available_cpus() - 1)


class ParsePool:
    """A process pool kept for the whole run, so batches do not pay for new workers.

    Batches below ``threshold`` rows, and a pool of one worker, are parsed in-process.
    """

    def __init__(
        self,
        worker_fn: Callable[[Any], Any],
        workers: int,
        threshold: int,
        before_start: Callable[[], None] | None = None,
    ) -> None:
        self._worker_fn = worker_fn
        self.workers = max(1, workers)
        self._threshold = threshold
        self._before_start = before_start
        self._pool: ProcessPoolExecutor | None = None

    def map(self, tasks: list[Any]) -> Any:
        if self.workers == 1 or len(tasks) < self._threshold:
            return map(self._worker_fn, tasks)
        if self._pool is None:
            if self._before_start is not None:
                self._before_start()
            self._pool = ProcessPoolExecutor(
                max_workers=self.workers, mp_context=_mp.get_context("spawn")
            )
        chunk = max(1, len(tasks) // (self.workers * 4))
        return self._pool.map(self._worker_fn, tasks, chunksize=chunk)

    def __enter__(self) -> "ParsePool":
        return self

    def __exit__(self, *_exc: Any) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=True, cancel_futures=True)
            self._pool = None


def stage_parse_pool(
    worker_fn: Callable[[Any], Any], stage: ParallelStage, workers: int
) -> ParsePool:
    """A run's parse pool of ``workers`` processes, with the stage's threshold and start hook."""
    return ParsePool(
        worker_fn, workers, stage.policy.parallel_threshold, stage.before_parallel_start
    )


# A batch read slower than this is logged as a warning, with its time.
_SLOW_READ_SECONDS = 60.0
# Longest wait for a parent row lock before the run fails.
_LOCK_TIMEOUT_MS = 600_000
_ID_SEPARATOR = "\0"

# Rows per executemany call.
_INSERT_CHUNK = 2_000

# mssql_python ODBC type codes for cursor.setinputsizes(). Explicit types keep a
# batch's binding independent of which row the driver would sample: strings are
# always bound as NVARCHAR, so non-ASCII text is never sent as single-byte text.
_SQL_BIGINT = -5
_SQL_WVARCHAR = -9
_SQL_TYPE_TIMESTAMP = 93
_MAX_INLINE_NVARCHAR = 4000


@dataclass(frozen=True)
class WatermarkUnpack:
    """What one unpack asset reads, where its checkpoint lives and how it writes."""

    parent_table: str
    parent_writer: tuple[str, str]
    dfm_schema: str
    dfm_table: str
    # SELECT clause for the parent columns ``parse_batch`` needs.
    select_parents: str
    # parent rows -> parsed results, in row order (CPU only, no database).
    parse_batch: Callable[[list[dict[str, Any]]], Any]
    # (write connection, parent rows, parsed results) -> None; writes and commits.
    write_batch: Callable[[Any, list[dict[str, Any]], Any], None]
    slice_max_rows: int
    batch_size: int
    # DFM checkpoints of the readers of the unpacked rows. A first delta run
    # (no checkpoint yet) starts at the earliest of them, or at the safe read
    # point when a reader has none, so it never unpacks the whole history.
    # Earlier parents are unpacked by run_history_unpack; the seed is recorded as
    # the end of the history it covers. Empty: the first run unpacks everything.
    seed_from: tuple[tuple[str, str], ...] = ()
    # The unpack's header table: lets a resumed history skip parents already unpacked.
    header_table: str = ""
    # The parent table's index on dw_timestamp_update, which the page reads follow.
    parent_ts_index: str = ""

    @property
    def history_table(self) -> str:
        """DFMState table of the history unpack's own checkpoint."""
        return f"{self.dfm_table}_history"

    @property
    def history_end_table(self) -> str:
        """DFMState table holding the last parent stamp the history unpack covers."""
        return f"{self.dfm_table}_history_end"


# "lock" is only spent by a write guard.
_PHASES = ("fetch", "parse", "lock", "delete", "insert", "commit")


@dataclass
class _Timing:
    """Seconds spent per phase."""

    seconds: dict[str, float] = field(default_factory=lambda: dict.fromkeys(_PHASES, 0.0))

    def add(self, phase: str, started: float) -> float:
        now = time.perf_counter()
        self.seconds[phase] += now - started
        return now

    def describe(self) -> str:
        return ", ".join(
            f"{phase} {self.seconds[phase]:.1f}s"
            for phase in _PHASES
            if phase != "lock" or self.seconds[phase]
        )


# (cursor, parent ids) -> the ids still to be written. Called by replace_parent_rows
# inside the batch's transaction, before anything is deleted; the rows of the
# other parents are neither deleted nor inserted.
WriteGuard = Callable[[Any, Sequence[Any]], set[Any]]

# Per writer thread: ``timing`` (the batch's write phases, which replace_parent_rows
# adds to), ``guard`` (a WriteGuard) and ``insert_only`` (insert, delete nothing).
_writer = threading.local()
_DROPPED_LOCK = threading.Lock()
# One guarded replace at a time per run: two writers holding parent rows deadlock each other.
_REPLACE_LOCK = threading.Lock()


@contextmanager
def _writer_state(**state: Any) -> Iterator[None]:
    """Set this writer thread's state for one write, and clear it afterwards."""
    for key, value in state.items():
        setattr(_writer, key, value)
    try:
        yield
    finally:
        for key in state:
            setattr(_writer, key, None)


def is_duplicate_key(exc: BaseException) -> bool:
    """A primary or unique key violation (SQL Server 2627 or 2601)."""
    text = str(exc)
    return "2627" in text or "2601" in text or "duplicate key" in text.lower()


@dataclass(frozen=True)
class UnpackRun:
    parents: int
    batches: int
    slices: int
    checkpoint: str | None


@dataclass(frozen=True)
class TableRows:
    """Rows to INSERT into one table, with the columns the writer binds as BIGINT/DATETIME2."""

    table: str
    columns: Sequence[str]
    rows: Sequence[dict[str, Any]]
    int_columns: frozenset[str]
    datetime_columns: frozenset[str] = frozenset()


def header_rows(
    table: str,
    columns: Sequence[str],
    int_columns: frozenset[str],
    headers: Sequence[dict[str, Any]],
) -> TableRows:
    """The header rows of a batch, with the two columns copied from the parent."""
    return TableRows(
        table,
        (*columns, "SRC_DW_TIMESTAMP_UPDATE", "dw_is_deleted"),
        headers,
        int_columns | {"dw_is_deleted"},
        frozenset({"SRC_DW_TIMESTAMP_UPDATE"}),
    )


def _input_sizes(
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
    int_columns: frozenset[str],
    datetime_columns: frozenset[str] = frozenset(),
) -> list[tuple[int, int, int]]:
    """setinputsizes spec: BIGINT, DATETIME2 or NVARCHAR sized to the batch's longest value."""
    sizes: list[tuple[int, int, int]] = []
    for idx, col in enumerate(columns):
        if col in int_columns:
            sizes.append((_SQL_BIGINT, 0, 0))
        elif col in datetime_columns:
            sizes.append((_SQL_TYPE_TIMESTAMP, 0, 0))
        else:
            width = max((utf16_len(r[idx]) for r in rows if r[idx] is not None), default=0)
            sizes.append((_SQL_WVARCHAR, max(1, width), 0))
    return sizes


def _insert_rows(cursor: Any, insert: TableRows) -> None:
    """INSERT ``insert.rows`` with explicit parameter types; never truncates.

    Rows with a string longer than the driver's inline limit are inserted one
    at a time without explicit sizes, so the driver streams them as
    NVARCHAR(MAX); the rest are inserted column-wise in chunks.
    """
    if not insert.rows:
        return
    columns = insert.columns
    col_list = ", ".join(f"[{c}]" for c in columns)
    placeholders = ", ".join("?" for _ in columns)
    sql = (
        f"INSERT INTO {safe_table_ref(insert.table)} ({col_list}, [dw_timestamp_insert], "
        f"[dw_timestamp_update]) VALUES ({placeholders}, {WRITE_TIMESTAMP_UTC}, "
        f"{WRITE_TIMESTAMP_UTC})"
    )
    text_idx = [
        i
        for i, c in enumerate(columns)
        if c not in insert.int_columns and c not in insert.datetime_columns
    ]
    short: list[tuple[Any, ...]] = []
    long: list[tuple[Any, ...]] = []
    for row in insert.rows:
        values = tuple(row[c] for c in columns)
        is_long = any(
            values[i] is not None and utf16_len(values[i]) > _MAX_INLINE_NVARCHAR for i in text_idx
        )
        (long if is_long else short).append(values)
    for chunk in chunked(short, _INSERT_CHUNK):
        cursor.setinputsizes(
            _input_sizes(columns, chunk, insert.int_columns, insert.datetime_columns)
        )
        cursor.executemany(sql, list(chunk))
    # A size above the inline limit is not a valid NVARCHAR precision, and the
    # driver only streams NVARCHAR(MAX) values (size 0) on its own detection
    # path. Long rows are rare, so each goes in a plain execute() without sizes.
    for values in long:
        cursor.execute(sql, values)


def _rollback_quietly(conn: Any) -> None:
    """Roll back after a failed batch without masking the original error."""
    try:
        conn.rollback()
    except Exception as exc:
        dg.get_dagster_logger().warning(f"Rollback after a failed batch failed: {exc!r}")


def replace_parent_rows(
    conn: Any,
    objekt_ids: Sequence[Any],
    delete_tables: Sequence[str],
    inserts: Sequence[TableRows],
) -> None:
    """Delete the parents' rows from ``delete_tables`` (in order), insert, commit.

    One transaction: on any error it is rolled back and the error re-raised.
    Every table carries ``OBJEKT_ID``; with a write guard set, only the parents
    it keeps are deleted and inserted. With ``insert_only`` set for the thread,
    nothing is deleted: a parent that already has rows fails on its key.
    """
    timing = getattr(_writer, "timing", None) or _Timing()
    guard = getattr(_writer, "guard", None)
    if getattr(_writer, "insert_only", None):
        delete_tables = ()
    cursor = conn.cursor()
    try:
        started = time.perf_counter()
        if guard is not None:
            kept = guard(cursor, objekt_ids)
            objekt_ids = [oid for oid in objekt_ids if oid in kept]
            inserts = [
                dataclasses.replace(t, rows=[r for r in t.rows if r["OBJEKT_ID"] in kept])
                for t in inserts
            ]
            started = timing.add("lock", started)
        for chunk in chunked(list(objekt_ids)):
            placeholders = ", ".join("?" for _ in chunk)
            for table in delete_tables:
                cursor.execute(
                    f"DELETE FROM {safe_table_ref(table)} WHERE [OBJEKT_ID] IN ({placeholders})",
                    tuple(chunk),
                )
        started = timing.add("delete", started)
        for insert in inserts:
            _insert_rows(cursor, insert)
        started = timing.add("insert", started)
        conn.commit()
        timing.add("commit", started)
    except BaseException:
        _rollback_quietly(conn)
        raise
    finally:
        cursor.close()


@contextmanager
def _bounded_lock_waits(*connections: Any) -> Iterator[None]:
    """No wait on a lock lasts forever, and this work is the deadlock victim.

    The settings are put back afterwards, because connections are pooled.
    """
    for conn in connections:
        _set_session(conn, f"SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT {_LOCK_TIMEOUT_MS}")
    try:
        yield
    finally:
        for conn in connections:
            _set_session(conn, "SET DEADLOCK_PRIORITY NORMAL; SET LOCK_TIMEOUT -1")


def _set_session(conn: Any, statement: str) -> None:
    cursor = conn.cursor()
    try:
        cursor.execute(statement)
    finally:
        cursor.close()


def _read_parent_id_pages(
    conn: Any, spec: WatermarkUnpack, query: str, params: tuple[Any, ...]
) -> list[str]:
    """The ids a parent query selects, one joined string per batch; no read stays open.

    Only the key is read, from the index, and the statement is finished and its
    transaction ended before anything is written. Joined strings keep the memory
    small when one archive MERGE stamped millions of parents alike.
    """
    if not query.startswith(spec.select_parents):
        raise ValueError("A parent query must start with the spec's SELECT clause")
    id_query = "SELECT [OBJEKT_ID]" + query[len(spec.select_parents) :]
    pages: list[str] = []
    cursor = conn.cursor()
    try:
        if params:
            cursor.execute(id_query, params)
        else:
            cursor.execute(id_query)
        while True:
            rows = cursor.fetchmany(spec.batch_size)
            if not rows:
                break
            pages.append(_ID_SEPARATOR.join(str(row[0]) for row in rows))
    finally:
        cursor.close()
    conn.commit()
    return pages


def _read_parents(conn: Any, spec: WatermarkUnpack, objekt_ids: list[str]) -> list[dict[str, Any]]:
    """One batch of parent rows, read to the end, with the read's transaction ended."""
    parents: list[dict[str, Any]] = []
    cursor = conn.cursor()
    try:
        for chunk in chunked(objekt_ids):
            placeholders = ", ".join("?" for _ in chunk)
            parents.extend(
                fetch_dicts(
                    cursor,
                    f"{spec.select_parents} FROM {safe_table_ref(spec.parent_table)} "
                    f"WHERE [OBJEKT_ID] IN ({placeholders})",
                    chunk,
                )
            )
    finally:
        cursor.close()
    conn.commit()
    if len(parents) != len(set(objekt_ids)):
        raise RuntimeError(
            f"Read {len(parents)} of {len(set(objekt_ids))} parents of {spec.parent_table}"
        )
    return parents


def _run_batches(
    write_conns: Sequence[Any],
    spec: WatermarkUnpack,
    next_batch: Callable[[], list[dict[str, Any]]],
) -> tuple[int, int]:
    """Read and parse the next batch while earlier ones are written; (parents, batches).

    Each write connection has one writer thread, so up to ``len(write_conns)``
    batches are written at once, each in its own transaction. Every read has
    finished and ended its transaction before its batch is handed to a writer, so
    a reader never holds a lock a writer waits for. Logs the seconds per phase for
    every batch and the rate for the whole run.
    """
    logger = dg.get_dagster_logger()
    total = _Timing()
    counts = [0, 0]
    started_all = time.perf_counter()
    free: queue.Queue[Any] = queue.Queue()
    for conn in write_conns:
        free.put(conn)

    def _write(parents: list[dict[str, Any]], parsed: Any, timing: _Timing) -> None:
        conn = free.get()
        try:
            with _writer_state(timing=timing):
                spec.write_batch(conn, parents, parsed)
        finally:
            free.put(conn)

    def _finish(job: tuple[Future, list[dict[str, Any]], _Timing]) -> None:
        future, parents, timing = job
        future.result()
        for phase in _PHASES:
            total.seconds[phase] += timing.seconds[phase]
        counts[0] += len(parents)
        counts[1] += 1
        logger.info(f"Batch {counts[1]}: {len(parents)} parents; {timing.describe()}")
        if timing.seconds["fetch"] > _SLOW_READ_SECONDS:
            logger.warning(
                f"Batch {counts[1]}: reading {len(parents)} parents took "
                f"{timing.seconds['fetch']:.0f}s"
            )

    pending: deque[tuple[Future, list[dict[str, Any]], _Timing]] = deque()
    with ThreadPoolExecutor(
        max_workers=len(write_conns), thread_name_prefix="xml-unpack-write"
    ) as writers:
        try:
            while True:
                timing = _Timing()
                started = time.perf_counter()
                parents = next_batch()
                started = timing.add("fetch", started)
                if not parents:
                    break
                parsed = spec.parse_batch(parents)
                timing.add("parse", started)
                while len(pending) >= len(write_conns):
                    _finish(pending.popleft())
                pending.append((writers.submit(_write, parents, parsed, timing), parents, timing))
            while pending:
                _finish(pending.popleft())
        finally:
            # Let the writes in flight end before their connections are closed.
            for future, _parents, _timing in pending:
                future.exception()
    if counts[1]:
        elapsed = time.perf_counter() - started_all
        logger.info(
            f"{counts[0]} parents in {counts[1]} batches with {len(write_conns)} writers, "
            f"{counts[0] / max(elapsed, 1e-9):.0f} parents/s; {total.describe()}"
        )
    return counts[0], counts[1]


def _process_query(
    mssql: MSSQLResource, spec: WatermarkUnpack, query: str, params: tuple[Any, ...]
) -> tuple[int, int]:
    """Unpack the parents a query selects (period and ids runs); (parents, batches).

    The ids are listed first, and each batch is read to the end before it is written.
    """
    with (
        mssql.get_connection() as read_conn,
        mssql.get_connection() as write_conn,
        _bounded_lock_waits(read_conn, write_conn),
    ):
        pages = iter(_read_parent_id_pages(read_conn, spec, query, params))

        def _next() -> list[dict[str, Any]]:
            page = next(pages, None)
            return [] if page is None else _read_parents(read_conn, spec, page.split(_ID_SEPARATOR))

        return _run_batches([write_conn], spec, _next)


def _page_query(
    spec: WatermarkUnpack,
    top: int,
    lower: Any,
    upper: Any,
    after: tuple[Any, Any] | None,
    skip_unpacked: bool,
) -> tuple[str, tuple[Any, ...]]:
    """One page of the slice ``(lower, upper]`` in index order: ``dw_timestamp_update``
    ascending, then ``OBJEKT_ID`` descending (the backward order of the descending index).

    With ``after`` (the last row of the previous page) the page holds the rest of that
    row's timestamp; the caller then continues with the later timestamps.
    """
    hint = (
        f" WITH (INDEX({safe_bracket_quote(spec.parent_ts_index)}))" if spec.parent_ts_index else ""
    )
    columns = spec.select_parents[len("SELECT ") :]
    sql = (
        f"SELECT TOP ({int(top)}) {columns} FROM {safe_table_ref(spec.parent_table)} "
        f"AS [p]{hint} WHERE "
    )
    if after is not None:
        sql += "[p].[dw_timestamp_update] = ? AND [p].[OBJEKT_ID] < ?"
        params: tuple[Any, ...] = after
    elif lower is not None:
        sql += "[p].[dw_timestamp_update] > ? AND [p].[dw_timestamp_update] <= ?"
        params = (lower, upper)
    else:
        sql += "[p].[dw_timestamp_update] <= ?"
        params = (upper,)
    if skip_unpacked:
        sql += (
            f" AND NOT EXISTS (SELECT 1 FROM {safe_table_ref(spec.header_table)} AS [h] "
            "WHERE [h].[OBJEKT_ID] = [p].[OBJEKT_ID] "
            "AND [h].[SRC_DW_TIMESTAMP_UPDATE] = [p].[dw_timestamp_update])"
        )
    sql += " ORDER BY [p].[dw_timestamp_update] ASC, [p].[OBJEKT_ID] DESC"
    return sql, params


def _read_page(
    conn: Any,
    spec: WatermarkUnpack,
    lower: Any,
    upper: Any,
    after: tuple[Any, Any] | None,
    skip_unpacked: bool,
) -> list[dict[str, Any]]:
    """The next batch of the slice, read to the end, with the read's transaction ended."""
    cursor = conn.cursor()
    try:
        rows: list[dict[str, Any]] = []
        if after is not None:
            sql, params = _page_query(spec, spec.batch_size, None, upper, after, skip_unpacked)
            rows = fetch_dicts(cursor, sql, params)
            lower = after[0]
        if len(rows) < spec.batch_size:
            sql, params = _page_query(
                spec, spec.batch_size - len(rows), lower, upper, None, skip_unpacked
            )
            rows.extend(fetch_dicts(cursor, sql, params))
    finally:
        cursor.close()
    conn.commit()
    return rows


def _process_slice(
    mssql: MSSQLResource,
    spec: WatermarkUnpack,
    lower: str | None,
    upper: str,
    skip_unpacked: bool = False,
    writers: int = 1,
) -> tuple[int, int]:
    """Unpack the parents of one slice, one page at a time; (parents, batches).

    Each page is one statement along the parent's ``dw_timestamp_update`` index, read
    to the end before the batch is written, by one of ``writers`` connections. With
    ``skip_unpacked`` parents whose header already holds this version are left out,
    so a stopped history run resumes where it stopped instead of redoing its slice.
    """
    if skip_unpacked and not spec.header_table:
        raise ValueError("skip_unpacked needs the spec's header_table")
    after: list[tuple[Any, Any] | None] = [None]
    with ExitStack() as stack:
        read_conn = stack.enter_context(mssql.get_connection())
        write_conns = [stack.enter_context(mssql.get_connection()) for _ in range(max(1, writers))]
        stack.enter_context(_bounded_lock_waits(read_conn, *write_conns))

        def _next() -> list[dict[str, Any]]:
            parents = _read_page(read_conn, spec, lower, upper, after[0], skip_unpacked)
            if parents:
                after[0] = (parents[-1]["dw_timestamp_update"], parents[-1]["OBJEKT_ID"])
            return parents

        return _run_batches(write_conns, spec, _next)


def _lookback(mssql: MSSQLResource, checkpoint: str, days: int) -> str:
    """The checkpoint moved back by ``days`` days, in the checkpoint's own text form."""
    with mssql.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(
                "SELECT CONVERT(NVARCHAR(50), DATEADD(day, -?, CAST(? AS DATETIME2)), 121)",
                (days, checkpoint),
            )
            row = cursor.fetchone()
        finally:
            cursor.close()
    return row[0]


def run_watermark_unpack(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    config: RunModeConfig,
    spec: WatermarkUnpack,
    summarize: Callable[[], None] | None = None,
    max_parents: int | None = None,
) -> UnpackRun:
    """Unpack the parents the run mode selects; see the module docstring.

    ``summarize`` runs after the last batch and before the DFM run is completed
    (for the asset's own totals in the log).
    """
    sliced = config.mode in ("delta", "full_load")
    if sliced and config.delta_column:
        raise ValueError(
            "delta_column is not supported in delta/full_load: the checkpoint is a "
            "watermark on the parent's dw_timestamp_update"
        )
    advance = sliced and config.should_advance_checkpoint

    dfm = DfmManager(mssql, context)
    run_ctx = dfm.start_dfm_run(
        spec.dfm_schema, spec.dfm_table, dagster_run_id=context.run_id, mode=config.mode
    )
    parents = batches = slices = 0
    new_checkpoint: str | None = None
    dropped = [0]
    guarded = _guarded(spec, dropped)
    try:
        if sliced:
            ceiling = dfm.safe_reader_checkpoint(run_ctx.started_at, writer=spec.parent_writer)
            if not ceiling:
                raise RuntimeError(f"No safe read point for {spec.parent_table}")
            lower = run_ctx.checkpoint if config.mode == "delta" else None
            if config.mode == "delta" and lower is None and spec.seed_from:
                # A recorded end is where the history stops, also after a reset of the
                # delta checkpoint: starting anywhere else would leave a gap.
                history_end = dfm.get_checkpoint(spec.dfm_schema, spec.history_end_table)
                lower = (
                    history_end
                    or resolve_min_checkpoint(
                        [dfm.get_checkpoint(schema, table) for schema, table in spec.seed_from]
                    )
                    or ceiling
                )
                context.log.info(
                    f"First run: starting at {lower} "
                    f"(readers: {', '.join('.'.join(key) for key in spec.seed_from)}); "
                    "earlier parents are unpacked by the history asset"
                )
                if advance:
                    # The end first: a checkpoint without an end means a full unpack.
                    if history_end is None:
                        dfm.set_checkpoint(
                            spec.dfm_schema, spec.history_end_table, value=lower, mode=config.mode
                        )
                    dfm.set_checkpoint(
                        spec.dfm_schema, spec.dfm_table, value=lower, mode=config.mode
                    )
                    new_checkpoint = lower
            if lower and config.lookback_days:
                lower = _lookback(mssql, lower, config.lookback_days)
            while True:
                with mssql.get_connection() as conn, _bounded_lock_waits(conn):
                    upper = next_delta_slice_bound(
                        conn, spec.parent_table, lower, spec.slice_max_rows, ceiling
                    )
                if upper is None:
                    break
                fetched, slice_batches = _process_slice(mssql, guarded, lower, upper)
                parents += fetched
                batches += slice_batches
                slices += 1
                context.log.info(
                    f"Unpacked {fetched} parents up to dw_timestamp_update {upper} "
                    f"(slice {slices})"
                )
                if advance:
                    dfm.set_checkpoint(
                        spec.dfm_schema, spec.dfm_table, value=upper, mode=config.mode
                    )
                    new_checkpoint = upper
                lower = upper
                if max_parents is not None and parents >= max_parents:
                    context.log.info(
                        f"Stopped at {parents} parents (budget {max_parents}); "
                        "the next run resumes at the checkpoint"
                    )
                    break
        else:
            query = build_fhir_archive_query(
                spec.parent_table,
                None,
                config,
                include_deleted=True,
                select_clause=spec.select_parents,
            )
            parents, batches = _process_query(mssql, guarded, query, ())

        if dropped[0]:
            context.log.info(f"Left {dropped[0]} parents that changed while unpacking")
        if summarize is not None:
            summarize()
        context.log.info(
            f"Unpacked {parents} parents of {spec.parent_table} in {batches} batches; "
            f"mode = {config.mode}, checkpoint -> {new_checkpoint}"
        )
        dfm.complete_dfm_run(run_ctx.log_id, checkpoint_after=new_checkpoint, rows_affected=parents)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise
    return UnpackRun(parents=parents, batches=batches, slices=slices, checkpoint=new_checkpoint)


def run_family_unpack(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    config: RunModeConfig,
    pool: ParsePool,
    spec: Callable[[ParsePool], WatermarkUnpack],
    summarize: Callable[[], None],
    stats_metadata: Callable[[], dict[str, Any]],
    max_parents: int | None = None,
) -> dg.MaterializeResult:
    """``run_watermark_unpack`` in the family's parse pool, as the asset's result."""
    with pool:
        run = run_watermark_unpack(
            context, mssql, config, spec(pool), summarize=summarize, max_parents=max_parents
        )
    return dg.MaterializeResult(
        metadata={
            "parent_count": dg.MetadataValue.int(run.parents),
            **stats_metadata(),
            "batch_count": dg.MetadataValue.int(run.batches),
            "slice_count": dg.MetadataValue.int(run.slices),
            "mode": dg.MetadataValue.text(config.mode),
            "checkpoint": dg.MetadataValue.text(run.checkpoint or ""),
        }
    )


def _launched_by_a_chain(context: Any) -> bool:
    """True for the daily and archive jobs and for an orchestrator's child runs."""
    run = getattr(context, "run", None)
    tags = getattr(run, "tags", None) or {}
    job_name = getattr(run, "job_name", "") or ""
    return "dagster/orchestrator" in tags or job_name.startswith(_CHAIN_JOB_PREFIXES)


def run_chain_unpack(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    config: RunModeConfig,
    family: str,
    run: Callable[[RunModeConfig, int | None], dg.MaterializeResult],
) -> dg.MaterializeResult:
    """Run the unpack the way the family's read switch requires.

    ``archive``: the builders depend on it. A failure fails the run, and a period run
    (the full load's archive step, whose window is on the source's axis) unpacks as a
    delta, so everything the builders may read is unpacked.

    ``parse``: the builders do not use it, so a chain must not pay for it. A chain's
    delta stops at the first slice boundary at or past a budget and resumes next run
    (a slice never splits one timestamp value, so parents stamped alike are unpacked
    in one go); a failure is logged in DFMRunLog and does not stop the builders; other
    modes are skipped. A run started by hand does
    what it was asked to, and fails visibly.
    """
    if reads_archive(DfmManager(mssql, context), family):
        return run(RunModeConfig(mode="delta") if config.mode == "period" else config, None)
    if not _launched_by_a_chain(context):
        return run(config, None)
    if config.mode != "delta":
        context.log.info(f"Unpack skipped: mode {config.mode} in a chain while FHIR parses")
        return dg.MaterializeResult(metadata={"skipped": dg.MetadataValue.bool(True)})
    try:
        return run(config, PARSE_CHAIN_MAX_PARENTS)
    except Exception as exc:  # noqa: BLE001 -- recorded in DFM; the builders parse the XML
        context.log.error(f"XML unpack failed; the FHIR builders do not depend on it yet: {exc}")
        return dg.MaterializeResult(
            metadata={
                "unpack_failed": dg.MetadataValue.bool(True),
                "error_type": dg.MetadataValue.text(type(exc).__name__),
            }
        )


# ---------------------------------------------------------------------------
# History: the parents at or before the first delta run's seed
# ---------------------------------------------------------------------------

_HISTORY_MODE = "history"

# Asset group of the history assets. No daily job selects it: the history runs
# only from ifdb_xml_history_job.
HISTORY_GROUP = "ifdb_xml_history"


class HistoryUnpackConfig(dg.Config):
    """How much history one run unpacks."""

    # Parents per run. The run finishes the slice in progress when it reaches
    # this, so it may unpack up to one slice more. 15 million is about two hours.
    max_parents: int = 15_000_000
    # Parse processes; 0 = one less than the CPUs the code server gives this run.
    parse_workers: int = 0
    # Batches written at once, each on its own connection.
    writers: int = 4
    # Leave out parents already unpacked at this version, so a stopped run resumes
    # inside its slice. Set false to unpack everything again after a parser change.
    skip_unpacked: bool = True


@dataclass(frozen=True)
class HistoryRun:
    parents: int
    batches: int
    slices: int
    dropped_changed: int
    checkpoint: str | None
    history_end: str | None
    complete: bool


def _unchanged_parents_guard(
    parent_table: str, read_stamps: dict[Any, Any], dropped: list[int]
) -> WriteGuard:
    """Write guard: keep the parents whose ``dw_timestamp_update`` is still the one read.

    It locks the batch's parent rows (UPDLOCK, HOLDLOCK) until the batch commits,
    so neither an archive MERGE nor another unpack can touch a kept parent before
    its rows are written. A parent that changed since it was read is left to the
    delta unpack, which may already have written the newer rows.
    ``_bounded_lock_waits`` makes this transaction, not the MERGE, the deadlock victim.
    A parent that no longer exists fails the run: parents are only soft-deleted, so it
    means a lost result, and skipping it would move the checkpoint past it for good.
    """

    def _guard(cursor: Any, objekt_ids: Sequence[Any]) -> set[Any]:
        current: dict[Any, Any] = {}
        for chunk in chunked(list(objekt_ids)):
            placeholders = ", ".join("?" for _ in chunk)
            cursor.execute(
                f"SELECT [OBJEKT_ID], [dw_timestamp_update] FROM {safe_table_ref(parent_table)} "
                f"WITH (UPDLOCK, HOLDLOCK) WHERE [OBJEKT_ID] IN ({placeholders})",
                tuple(chunk),
            )
            current.update((row[0], row[1]) for row in cursor.fetchall())
        absent = set(objekt_ids) - current.keys()
        if absent:
            raise RuntimeError(f"{len(absent)} parents of {parent_table} were not found")
        kept = {oid for oid in objekt_ids if oid in current and current[oid] == read_stamps[oid]}
        with _DROPPED_LOCK:
            dropped[0] += len(objekt_ids) - len(kept)
        return kept

    return _guard


def _guarded(spec: WatermarkUnpack, dropped: list[int]) -> WatermarkUnpack:
    """``spec`` whose batches are written through the unchanged-parents guard."""

    def _write_batch(conn: Any, parents: list[dict[str, Any]], parsed: Any) -> None:
        stamps = {p["OBJEKT_ID"]: p["dw_timestamp_update"] for p in parents}
        guard = _unchanged_parents_guard(spec.parent_table, stamps, dropped)
        with _writer_state(guard=guard):
            spec.write_batch(conn, parents, parsed)

    return dataclasses.replace(spec, write_batch=_write_batch)


def _parents_with_rows(conn: Any, header_table: str, objekt_ids: list[Any]) -> set[Any]:
    """The parents that already have a header, in any version."""
    found: set[Any] = set()
    cursor = conn.cursor()
    try:
        for chunk in chunked(objekt_ids):
            placeholders = ", ".join("?" for _ in chunk)
            cursor.execute(
                f"SELECT [OBJEKT_ID] FROM {safe_table_ref(header_table)} "
                f"WHERE [OBJEKT_ID] IN ({placeholders})",
                tuple(chunk),
            )
            found.update(row[0] for row in cursor.fetchall())
    finally:
        cursor.close()
    return found


def _history_writes(spec: WatermarkUnpack, dropped: list[int]) -> WatermarkUnpack:
    """``spec`` whose history batches insert new parents and replace the others.

    A parent without rows is only inserted, with no lock on the parent and nothing
    to delete, so several writers can run at once. A parent that already has rows (an
    older version) goes through the guarded replace, one batch at a time across the
    run's writers. If another unpack inserts a
    parent between the check and the insert, the key violation rolls the insert back
    and the whole batch is replaced instead.

    The header row is where this insert meets a guarded replace (delta, period, ids)
    of the same parent. A replace deletes the header first, so it waits for an insert
    in flight to commit and then removes all of that parent's rows. A replace that
    passed its header delete before the insert began fails on the header's key; its
    batch is rolled back and its next run replaces the parent. The key also keeps this
    insert from overwriting a newer header that is already committed.
    """
    guarded = _guarded(spec, dropped)

    def _write_batch(conn: Any, parents: list[dict[str, Any]], parsed: Any) -> None:
        existing = _parents_with_rows(conn, spec.header_table, [p["OBJEKT_ID"] for p in parents])
        fresh = [i for i, p in enumerate(parents) if p["OBJEKT_ID"] not in existing]
        rest = [i for i, p in enumerate(parents) if p["OBJEKT_ID"] in existing]
        if fresh:
            try:
                with _writer_state(insert_only=True):
                    spec.write_batch(conn, [parents[i] for i in fresh], [parsed[i] for i in fresh])
            except Exception as exc:
                if not is_duplicate_key(exc):
                    raise
                rest = list(range(len(parents)))
        if rest:
            with _REPLACE_LOCK:
                guarded.write_batch(conn, [parents[i] for i in rest], [parsed[i] for i in rest])

    return dataclasses.replace(spec, write_batch=_write_batch)


def run_history_unpack(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    spec: WatermarkUnpack,
    max_parents: int,
    summarize: Callable[[], None] | None = None,
    skip_unpacked: bool = True,
    writers: int = 1,
) -> HistoryRun:
    """Unpack the next part of the history, oldest first, through the spec's parse and write steps.

    The history is every parent stamped at or before ``<dfm_table>_history_end``,
    recorded by the delta unpack's seeded first run. Without it there is nothing
    to do: the delta unpack covers everything (it has a checkpoint, and the run
    reports the history complete, as ``read_switch.history_is_unpacked`` does), or
    it has not run yet (not complete). Slices are cut as in
    the delta unpack, capped at the end; the history checkpoint advances after
    every slice, and the run stops at the first slice boundary at or past
    ``max_parents``. Parents that change while a batch is in flight are left to
    the delta unpack (see ``_unchanged_parents_guard``).
    """
    if max_parents < 1:
        raise ValueError("max_parents must be at least 1")
    logger = context.log
    dfm = DfmManager(mssql, context)
    run_ctx = dfm.start_dfm_run(
        spec.dfm_schema, spec.history_table, dagster_run_id=context.run_id, mode=_HISTORY_MODE
    )
    lower = run_ctx.checkpoint
    parents = batches = slices = 0
    dropped = [0]
    new_checkpoint: str | None = None
    complete = False
    end: str | None = None
    try:
        end = dfm.get_checkpoint(spec.dfm_schema, spec.history_end_table)
        if end is None:
            complete = dfm.get_checkpoint(spec.dfm_schema, spec.dfm_table) is not None
            logger.info(
                f"Nothing to unpack: no history end in DFMState "
                f"{spec.dfm_schema}.{spec.history_end_table}; "
                + (
                    "the delta unpack covers everything"
                    if complete
                    else "the delta unpack has not run yet"
                )
            )
        else:
            history_spec = _history_writes(spec, dropped)
            logger.info(f"History of {spec.parent_table} from {lower or 'the start'} up to {end}")
            while parents < max_parents:
                with mssql.get_connection() as conn, _bounded_lock_waits(conn):
                    upper = next_delta_slice_bound(
                        conn, spec.parent_table, lower, spec.slice_max_rows, ceiling=end
                    )
                if upper is None:
                    complete = True
                    if lower != end:
                        dfm.set_checkpoint(
                            spec.dfm_schema, spec.history_table, value=end, mode=_HISTORY_MODE
                        )
                        new_checkpoint = end
                    break
                fetched, slice_batches = _process_slice(
                    mssql, history_spec, lower, upper, skip_unpacked=skip_unpacked, writers=writers
                )
                parents += fetched
                batches += slice_batches
                slices += 1
                dfm.set_checkpoint(
                    spec.dfm_schema, spec.history_table, value=upper, mode=_HISTORY_MODE
                )
                new_checkpoint = lower = upper
                logger.info(
                    f"Unpacked {fetched} history parents up to dw_timestamp_update {upper} "
                    f"(slice {slices}, {parents} in this run)"
                )
            if complete:
                logger.info(f"History of {spec.parent_table} is complete up to {end}")
            else:
                logger.info(f"Stopped at {parents} parents (max_parents {max_parents})")
            if dropped[0]:
                logger.info(
                    f"Left {dropped[0]} parents that changed while unpacking to the delta unpack"
                )

        if summarize is not None:
            summarize()
        dfm.complete_dfm_run(run_ctx.log_id, checkpoint_after=new_checkpoint, rows_affected=parents)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise
    return HistoryRun(
        parents=parents,
        batches=batches,
        slices=slices,
        dropped_changed=dropped[0],
        checkpoint=new_checkpoint or lower,
        history_end=end,
        complete=complete,
    )


def run_family_history(
    context: dg.AssetExecutionContext,
    mssql: MSSQLResource,
    parse_pool: Callable[[int], ParsePool],
    spec: Callable[[ParsePool], WatermarkUnpack],
    summarize: Callable[[], None],
    stats_metadata: Callable[[], dict[str, Any]],
    max_parents: int,
    skip_unpacked: bool = True,
    parse_workers: int = 0,
    writers: int = 1,
) -> dg.MaterializeResult:
    """``run_history_unpack`` in a pool sized for a history run, as the asset's result."""
    workers = history_parse_workers(parse_workers)
    context.log.info(f"Parsing with {workers} processes ({available_cpus()} CPUs available)")
    with parse_pool(workers) as pool:
        run = run_history_unpack(
            context,
            mssql,
            spec(pool),
            max_parents,
            summarize=summarize,
            skip_unpacked=skip_unpacked,
            writers=writers,
        )
    return dg.MaterializeResult(metadata=history_metadata(run, stats_metadata()))


def history_metadata(run: HistoryRun, extra: dict[str, Any]) -> dict[str, Any]:
    """Asset metadata of a history run, with the family's own counts in ``extra``."""
    return {
        "parent_count": dg.MetadataValue.int(run.parents),
        "batch_count": dg.MetadataValue.int(run.batches),
        "slice_count": dg.MetadataValue.int(run.slices),
        "dropped_changed_count": dg.MetadataValue.int(run.dropped_changed),
        "checkpoint": dg.MetadataValue.text(run.checkpoint or ""),
        "history_end": dg.MetadataValue.text(run.history_end or ""),
        "complete": dg.MetadataValue.bool(run.complete),
        **extra,
    }
