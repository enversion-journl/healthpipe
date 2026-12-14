# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""dw_sk_Borger and populationsansvar on the fct and dm tables in BORGER_KEYS_CONFIG."""

from dataclasses import dataclass
from typing import Any

from core.dfm_manager import SCHEMA_TO_TARGET_TYPE
from DSA.FHIR.utils.sql_on_fhir.dw_keys import POPULATIONSANSVAR, UNKNOWN
from DSA.SQL.checks.discovery import get_primary_key_columns
from utils.sql import key_batches
from utils.sql.borger_version import (
    borger_version_apply,
    populationsansvar_differs_sql,
    populationsansvar_null_with_version_sql,
)
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

WRITTEN_COLUMNS = ("dw_sk_Borger", POPULATIONSANSVAR)

# A rebuild of a large fact holds the table's lock for minutes.
TABLE_LOCK_TIMEOUT_MS = 300_000

DEFAULT_TIME_COLUMN = "dw_haendelsestidspunkt"


def table_lock_name(schema: str, table: str) -> str:
    """Application-lock name shared by every writer of ``<schema>.<table>``."""
    return f"dwh-table-{schema}-{table}".lower()


@dataclass(frozen=True)
class BorgerKeysConfig:
    """A table whose writer is ``writer_asset``; ``times`` are DATETIME2 columns, first non-NULL."""

    schema: str
    table: str
    writer_asset: str
    times: tuple[str, ...] = (DEFAULT_TIME_COLUMN,)

    def __post_init__(self) -> None:
        if self.schema not in SCHEMA_TO_TARGET_TYPE or self.schema in {"fhir", "arc", "ext"}:
            raise ValueError(f"{self.schema}.{self.table}: give a DWH schema such as fct or dm")
        if not self.times:
            raise ValueError(f"{self.schema}.{self.table}: needs at least one time column")

    @property
    def qualified_table(self) -> str:
        return f"[{self.schema}].[{self.table}]"

    @property
    def asset_name(self) -> str:
        return f"borger_keys_{self.schema}_{self.table}"

    @property
    def checkpoint_table(self) -> str:
        return f"{self.table}_BorgerKeys"

    @property
    def checkpoint_borger(self) -> str:
        return f"{self.table}_BorgerKeys_Borger"

    @property
    def lock_name(self) -> str:
        return table_lock_name(self.schema, self.table)


def read_primary_key(cursor: Any, cfg: BorgerKeysConfig) -> str:
    """The table's one-column primary key; raises when the table is missing or has none."""
    columns = sorted(get_primary_key_columns(cursor, cfg.schema, cfg.table))
    if len(columns) != 1:
        raise ValueError(
            f"{cfg.schema}.{cfg.table}: needs a one-column primary key, found {columns or 'none'}"
        )
    return columns[0]


def row_time_sql(cfg: BorgerKeysConfig, alias: str = "f") -> str:
    """The row's time: the first of the time columns that holds one."""
    columns = [f"{alias}.[{c}]" for c in cfg.times]
    return f"COALESCE({', '.join(columns)})" if len(columns) > 1 else columns[0]


def computed_apply_sql(cfg: BorgerKeysConfig, alias: str = "f") -> str:
    """``CROSS APPLY (...) AS computed``: the lookup's result for the row ``alias``."""
    borger = f"{alias}.[dw_ek_Borger]"
    version = borger_version_apply("dw_ek_Borger", borger, "row_time.t")
    return f"""CROSS APPLY (
            SELECT
                CASE WHEN {borger} < 0 THEN {borger}
                     ELSE COALESCE(borger_version.dw_sk_Borger, {UNKNOWN}) END AS dw_sk_Borger,
                CASE WHEN {borger} < 0 THEN NULL
                     ELSE borger_version.populationsansvar END AS {POPULATIONSANSVAR}
            FROM (SELECT 1 AS x) AS e
            CROSS APPLY (SELECT {row_time_sql(cfg, alias)} AS t) AS row_time
            {version}
        ) AS computed"""


def new_row_keys_sql(cfg: BorgerKeysConfig, alias: str) -> tuple[str, str]:
    """(SELECT items, ``CROSS APPLY``) that give the row ``alias`` the values the asset writes,
    for the table writer's INSERT."""
    return ", ".join(f"computed.[{c}]" for c in WRITTEN_COLUMNS), computed_apply_sql(cfg, alias)


def differs_sql(alias: str = "f") -> dict[str, str]:
    """Per written column, the predicate that the row ``alias`` differs from ``computed``."""
    return {
        "dw_sk_Borger": f"{alias}.[dw_sk_Borger] <> computed.[dw_sk_Borger]",
        POPULATIONSANSVAR: populationsansvar_differs_sql(alias),
    }


def candidates_sql(cfg: BorgerKeysConfig, primary_key: str) -> tuple[str, list[str]]:
    """(SQL filling ``#candidates`` with the rows to re-evaluate and SELECTing the count, the
    checkpoint bound to each ``?`` in order).

    The first branch recomputes rows a writer's UPDATE changed: writers set the keys on INSERT
    only.

    ``>=``, not ``>``: the timestamps and the run start are rounded to whole seconds, so a
    write in the checkpoint's second carries the checkpoint's value.
    """
    pk = f"f.[{primary_key}]"
    sql = f"""
        SET NOCOUNT ON;
        INSERT INTO {key_batches.CANDIDATES} ([{primary_key}])
        SELECT {pk} FROM {cfg.qualified_table} AS f WHERE f.dw_timestamp_update >= ?
        UNION
        SELECT {pk} FROM {cfg.qualified_table} AS f
        WHERE f.[dw_ek_Borger] IN (
            SELECT d.dw_ek_Borger FROM [dim].[Borger] AS d WHERE d.dw_timestamp_update >= ?
        );
        SELECT COUNT_BIG(*) FROM {key_batches.CANDIDATES};
    """
    return sql, [cfg.checkpoint_table, cfg.checkpoint_borger]


def _candidates_join(primary_key: str, from_candidates: bool) -> str:
    if not from_candidates:
        return ""
    return f"JOIN {key_batches.CANDIDATES} AS k ON k.[{primary_key}] = f.[{primary_key}]"


def update_sql(cfg: BorgerKeysConfig, primary_key: str, *, from_candidates: bool) -> str:
    """UPDATE one batch ``(lower, upper]`` of the primary key and SELECT the number of rows
    written.

    Parameters, in order: lower (twice, NULL for the first batch) and upper.
    """
    assignments = ",\n            ".join(f"f.[{c}] = computed.[{c}]" for c in WRITTEN_COLUMNS)
    changed = "\n           OR ".join(differs_sql("f").values())
    return f"""
        SET NOCOUNT ON;
        UPDATE f
        SET {assignments},
            f.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
        FROM {cfg.qualified_table} AS f
        {_candidates_join(primary_key, from_candidates)}
        {computed_apply_sql(cfg, "f")}
        WHERE (? IS NULL OR f.[{primary_key}] > ?)
          AND f.[{primary_key}] <= ?
          AND ({changed});
        SELECT @@ROWCOUNT;
    """


def reasons_sql(cfg: BorgerKeysConfig, alias: str = "f") -> dict[str, str]:
    """Per reason a row has ``dw_sk_Borger = -1``, the predicate on the row ``alias``."""
    borger = f"{alias}.[dw_ek_Borger]"
    row_time = row_time_sql(cfg, alias)
    return {
        "unknown_borger": f"{borger} = {UNKNOWN}",
        "no_time": f"{borger} > 0 AND {row_time} IS NULL",
        "no_live_version": f"{borger} > 0 AND {row_time} IS NOT NULL",
    }


def distribution_sql(cfg: BorgerKeysConfig, primary_key: str, *, from_candidates: bool) -> str:
    """Rows with a version, rows with -1 per reason, and rows with a version but no
    ``populationsansvar``, in the table or its candidates."""
    minus_one = f"f.[dw_sk_Borger] = {UNKNOWN}"
    parts = [
        "COALESCE(SUM(CASE WHEN f.[dw_sk_Borger] > 0 THEN 1 ELSE 0 END), 0) AS [found]",
        *(
            f"COALESCE(SUM(CASE WHEN {minus_one} AND {predicate} THEN 1 ELSE 0 END), 0) "
            f"AS [{reason}]"
            for reason, predicate in reasons_sql(cfg, "f").items()
        ),
        populationsansvar_null_with_version_sql("f"),
    ]
    return (
        f"SELECT {', '.join(parts)} FROM {cfg.qualified_table} AS f "
        f"{_candidates_join(primary_key, from_candidates)}"
    )


def run_borger_keys(
    cursor: Any,
    conn: Any,
    cfg: BorgerKeysConfig,
    *,
    full: bool,
    checkpoints: dict[str, str | None],
    log: Any,
) -> dict[str, Any]:
    """Re-evaluate the table, or its candidates, in primary-key batches."""
    primary_key = read_primary_key(cursor, cfg)
    candidates: int | None = None
    if not full:
        sql, bound_checkpoints = candidates_sql(cfg, primary_key)
        candidates = key_batches.fill_candidates(
            cursor,
            conn,
            cfg.qualified_table,
            [primary_key],
            sql,
            [checkpoints[name] for name in bound_checkpoints],
        )
        log.info("%s.%s: %d candidate rows", cfg.schema, cfg.table, candidates)

    written = batches = 0
    if candidates != 0:
        written, batches = key_batches.run_batches(
            cursor,
            conn,
            key_batches.batch_bound_sql(
                key_batches.CANDIDATES if not full else cfg.qualified_table, primary_key
            ),
            update_sql(cfg, primary_key, from_candidates=not full),
        )
    log.info("%s.%s: %d rows written in %d batch(es)", cfg.schema, cfg.table, written, batches)

    distribution = None
    if candidates != 0:
        cursor.execute(distribution_sql(cfg, primary_key, from_candidates=not full))
        names = [d[0] for d in cursor.description]
        distribution = dict(zip(names, (int(v or 0) for v in cursor.fetchone()), strict=True))
        if distribution["unknown_borger"]:
            log.info(
                "%s.%s: %d rows evaluated without a borger (dw_ek_Borger = -1)",
                cfg.schema,
                cfg.table,
                distribution["unknown_borger"],
            )
        if distribution["no_time"] or distribution["no_live_version"]:
            log.warning(
                "%s.%s: dw_sk_Borger -1 among the rows evaluated with a borger: "
                "no_time=%d (%s), no_live_version=%d (dim.Borger)",
                cfg.schema,
                cfg.table,
                distribution["no_time"],
                ", ".join(cfg.times),
                distribution["no_live_version"],
            )

    cursor.execute(key_batches.watermark_sql(cfg.qualified_table))
    row = cursor.fetchone()
    return {
        "primary_key": primary_key,
        "candidates": candidates,
        "rows_written": written,
        "batches": batches,
        "distribution": distribution,
        "table_watermark": row[0] if row else None,
    }
