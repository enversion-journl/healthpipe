# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""dw_ek_Borger, dw_sk_Borger, populationsansvar and dw_ek_Organisation on the flat fhir.*
tables.

Runs after the SoF load of a table and updates the keys in place. A row is re-evaluated
when the fhir row changed, when its borger changed in dim.Borger, when its organisation
changed in dim.Organisation, or when a row it reads its patient, time or organisation from
changed; it is written only when a key or ``populationsansvar`` gets a new value, and only
then does ``dw_timestamp_update`` move, so the DSO sync stays a delta.

Lookup rules (see docs/architecture/fhir_dw_keys.md):

* ``dw_ek_Borger``: dim.Borger on ``fhir_Patient_id``, also when every version of the
  borger is soft-deleted. A child table reads the patient from its parent row.
* ``dw_sk_Borger``: the live version whose ``[dw_valid_from, dw_valid_to)`` holds the row's
  time; on overlap the newest ``dw_valid_from`` wins, as in ``dbo.GetBorgerSK_TVF``. The
  function is not reused because it reads WITH (NOLOCK), and a persisted key read from a
  rolled-back dim_Borger version would never be re-evaluated. The time is the first of an
  ordered list of columns that holds one, on the row itself or on a referenced row.
* ``populationsansvar``: the version's ``populationsansvar``, read in the same lookup; NULL
  when ``dw_sk_Borger`` is -1.
* ``dw_ek_Organisation``: dim.Organisation on ``fhir_Organization_id``. A table with more
  than one organisation reference carries one key per role, ``dw_ek_Organisation_<role>``.
  A key can instead inherit the ``dw_ek_Organisation`` of a referenced keyed table, and
  takes the first of an ordered list of sources that has one.
* -1 when the reference is missing or not found; ``dw_sk_Borger`` is also -1 when the row
  has no time. The fhir row's own ``dw_is_deleted`` plays no part.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

UNKNOWN = -1
POPULATIONSANSVAR = "populationsansvar"

# dim_Organisation logs no DFM run and commits once at its end, so its read bound cannot
# be held back to a run in flight; re-reading this much before the run start covers one.
# The same bound is used for every referenced fhir table.
ORGANISATION_READ_MARGIN = timedelta(hours=1)

BATCH_ROWS = 250_000


def _single_primary_key(via: "DWKeysConfig") -> str:
    if len(via.primary_keys) != 1:
        raise ValueError(f"{via.table}: reference only a table with a one-column primary key")
    return via.primary_keys[0]


@dataclass(frozen=True)
class PatientSource:
    """The patient reference column, on the row itself or, with ``via``, on the row of that
    keyed table whose primary key the row's ``reference_column`` holds."""

    column: str
    reference_column: str | None = None
    via: "DWKeysConfig | None" = None

    def __post_init__(self) -> None:
        if (self.reference_column is None) != (self.via is None):
            raise ValueError(f"{self.column}: reference_column and via must be set together")
        if self.via is not None:
            _single_primary_key(self.via)


@dataclass(frozen=True)
class TimeSource:
    """One column the row's time can come from.

    With ``via`` the column is on the row of that keyed table whose primary key the row's
    ``reference_column`` holds. A text column holds the raw FHIR dateTime.
    """

    column: str
    is_text: bool = False
    reference_column: str | None = None
    via: "DWKeysConfig | None" = None

    def __post_init__(self) -> None:
        if (self.reference_column is None) != (self.via is None):
            raise ValueError(f"{self.column}: reference_column and via must be set together")
        if self.via is not None:
            _single_primary_key(self.via)

    @property
    def label(self) -> str:
        return f"{self.via.table}.{self.column}" if self.via is not None else self.column


@dataclass(frozen=True)
class OrganisationSource:
    """One organisation reference column.

    With ``via`` the column references that table's primary key, and the organisation is
    that table's ``dw_ek_Organisation``.
    """

    column: str
    via: "DWKeysConfig | None" = None

    def __post_init__(self) -> None:
        if self.via is None:
            return
        _single_primary_key(self.via)
        if [o.key_column for o in self.via.organisations] != ["dw_ek_Organisation"]:
            raise ValueError(f"{self.via.table}: inherit only from a single dw_ek_Organisation")

    @property
    def label(self) -> str:
        return f"fhir.{self.via.table}" if self.via is not None else "dim.Organisation"


@dataclass(frozen=True)
class OrganisationKey:
    """One organisation dw-key, filled from the first of its sources that has one."""

    sources: tuple[OrganisationSource, ...]
    role: str | None = None

    def __post_init__(self) -> None:
        if not self.sources:
            raise ValueError(f"{self.key_column}: needs at least one source")

    @property
    def key_column(self) -> str:
        return f"dw_ek_Organisation_{self.role}" if self.role else "dw_ek_Organisation"

    @property
    def alias(self) -> str:
        return f"organisation_{self.role}" if self.role else "organisation"


@dataclass(frozen=True)
class DWKeysConfig:
    """Which columns of one flat table carry the references the keys are looked up from."""

    asset_suffix: str
    table: str
    # Batches run over ranges of the first column.
    primary_keys: tuple[str, ...]
    organisations: tuple[OrganisationKey, ...]
    patient: PatientSource | None = None
    times: tuple[TimeSource, ...] = ()

    def __post_init__(self) -> None:
        if not self.primary_keys:
            raise ValueError(f"{self.table}: needs a primary key")
        if (self.patient is None) != (not self.times):
            raise ValueError(f"{self.table}: patient and times must be set together")
        if not self.organisations:
            raise ValueError(f"{self.table}: needs at least one organisation column")
        if len(self.organisations) > 1 and not all(o.role for o in self.organisations):
            raise ValueError(f"{self.table}: more than one organisation column needs a role each")
        if len({o.key_column for o in self.organisations}) != len(self.organisations):
            raise ValueError(f"{self.table}: organisation roles must be distinct")

    @property
    def has_borger(self) -> bool:
        return self.patient is not None

    @property
    def asset_name(self) -> str:
        return f"fhir_dw_keys_{self.asset_suffix}"

    @property
    def checkpoint_fhir(self) -> str:
        return f"{self.table}_DWKeys"

    @property
    def checkpoint_borger(self) -> str:
        return f"{self.table}_DWKeys_Borger"

    @property
    def checkpoint_organisation(self) -> str:
        return f"{self.table}_DWKeys_Organisation"

    @property
    def references(self) -> tuple[tuple[str, "DWKeysConfig"], ...]:
        """Distinct (reference column, keyed table) pairs a patient, time or organisation is read
        through."""
        pairs: dict[tuple[str, str], tuple[str, DWKeysConfig]] = {}
        patient = self.patient
        if patient is not None and patient.via is not None and patient.reference_column is not None:
            pairs[(patient.reference_column, patient.via.table)] = (
                patient.reference_column,
                patient.via,
            )
        for time in self.times:
            if time.via is not None and time.reference_column is not None:
                pairs.setdefault(
                    (time.reference_column, time.via.table), (time.reference_column, time.via)
                )
        for organisation in self.organisations:
            for source in organisation.sources:
                if source.via is not None:
                    pairs.setdefault((source.column, source.via.table), (source.column, source.via))
        return tuple(pairs.values())

    @property
    def dimension_organisation_columns(self) -> tuple[str, ...]:
        """Distinct columns looked up in dim.Organisation."""
        columns = [s.column for o in self.organisations for s in o.sources if s.via is None]
        return tuple(dict.fromkeys(columns))


def key_columns(cfg: DWKeysConfig) -> list[str]:
    columns = ["dw_ek_Borger", "dw_sk_Borger"] if cfg.has_borger else []
    return [*columns, *(o.key_column for o in cfg.organisations)]


def written_columns(cfg: DWKeysConfig) -> list[str]:
    """The key columns and, on a table with borger keys, ``populationsansvar``."""
    return [*key_columns(cfg), *([POPULATIONSANSVAR] if cfg.has_borger else [])]


def key_sources(cfg: DWKeysConfig) -> dict[str, str]:
    """Per key column, where a -1 comes from."""
    sources = (
        {
            "dw_ek_Borger": "dim.Borger",
            "dw_sk_Borger": f"dim.Borger, or no time in {', '.join(t.label for t in cfg.times)}",
        }
        if cfg.has_borger
        else {}
    )
    for organisation in cfg.organisations:
        sources[organisation.key_column] = ", ".join(s.label for s in organisation.sources)
    return sources


def time_value(column: str, *, is_text: bool) -> str:
    """``column`` as DATETIME2(0); NULL when absent, empty or unparseable.

    A text column is read as the clock time it carries, as the EpisodeOfCare period
    columns are loaded: any offset is dropped, not converted, and YYYY / YYYY-MM padded.
    """
    if not is_text:
        return column
    value = f"NULLIF({column}, N'')"
    return (
        f"CASE WHEN {value} LIKE N'[0-9][0-9][0-9][0-9]' "
        f"THEN TRY_CONVERT(DATETIME2(0), {value} + N'-01-01', 120) "
        f"WHEN {value} LIKE N'[0-9][0-9][0-9][0-9]-[0-9][0-9]' "
        f"THEN TRY_CONVERT(DATETIME2(0), {value} + N'-01', 120) "
        f"ELSE TRY_CONVERT(DATETIME2(0), REPLACE(LEFT({value}, 19), N'T', N' '), 120) END"
    )


def _time_columns(cfg: DWKeysConfig, alias: str) -> tuple[list[str], list[str]]:
    """(raw column per time source, OUTER APPLY blocks reading the referenced rows)."""
    columns = []
    applies = []
    for i, time in enumerate(cfg.times):
        if time.via is None:
            columns.append(f"{alias}.[{time.column}]")
            continue
        applies.append(
            f"""OUTER APPLY (
            SELECT v.[{time.column}] AS t
            FROM [fhir].[{time.via.table}] AS v
            WHERE v.[{_single_primary_key(time.via)}] = {alias}.[{time.reference_column}]
        ) AS time_{i}"""
        )
        columns.append(f"time_{i}.t")
    return columns, applies


def row_time_sql(cfg: DWKeysConfig, alias: str = "f") -> tuple[str, list[str]]:
    """(the row's time as DATETIME2(0), OUTER APPLY blocks it reads from) for the row ``alias``."""
    columns, applies = _time_columns(cfg, alias)
    times = ", ".join(
        time_value(c, is_text=t.is_text) for c, t in zip(columns, cfg.times, strict=True)
    )
    return (f"COALESCE({times})" if len(columns) > 1 else times), applies


def lookup_sql(cfg: DWKeysConfig, alias: str = "f") -> tuple[str, str]:
    """(SELECT list producing the key columns, OUTER APPLY blocks) for the row ``alias``."""
    expressions = []
    applies = []
    if cfg.patient is not None:
        patient = f"{alias}.[{cfg.patient.column}]"
        if cfg.patient.via is not None:
            applies.append(
                f"""OUTER APPLY (
            SELECT v.[{cfg.patient.column}] AS patient_id
            FROM [fhir].[{cfg.patient.via.table}] AS v
            WHERE v.[{_single_primary_key(cfg.patient.via)}] = {alias}.[{cfg.patient.reference_column}]
        ) AS patient"""
            )
            patient = "patient.patient_id"
        row_time, time_applies = row_time_sql(cfg, alias)
        expressions += [
            f"COALESCE(borger_entity.dw_ek_Borger, {UNKNOWN}) AS dw_ek_Borger",
            f"COALESCE(borger_version.dw_sk_Borger, {UNKNOWN}) AS dw_sk_Borger",
            f"borger_version.populationsansvar AS {POPULATIONSANSVAR}",
        ]
        applies += [
            f"""OUTER APPLY (
                SELECT TOP (1) d.dw_ek_Borger
                FROM [dim].[Borger] AS d
                WHERE d.fhir_Patient_id = {patient}
                ORDER BY d.dw_is_deleted, d.dw_valid_from DESC
            ) AS borger_entity""",
            *time_applies,
            f"CROSS APPLY (SELECT {row_time} AS t) AS row_time",
            f"""OUTER APPLY (
                SELECT TOP (1) d.dw_sk_Borger, d.populationsansvar
                FROM [dim].[Borger] AS d
                WHERE d.fhir_Patient_id = {patient}
                  AND d.dw_is_deleted = 0
                  AND row_time.t >= d.dw_valid_from
                  AND row_time.t < d.dw_valid_to
                ORDER BY d.dw_valid_from DESC, d.dw_sk_Borger DESC
            ) AS borger_version""",
        ]
    for organisation in cfg.organisations:
        found = []
        for j, source in enumerate(organisation.sources):
            source_alias = f"{organisation.alias}_{j}"
            found.append(f"NULLIF({source_alias}.dw_ek_Organisation, {UNKNOWN})")
            if source.via is not None:
                applies.append(
                    f"""OUTER APPLY (
            SELECT v.dw_ek_Organisation
            FROM [fhir].[{source.via.table}] AS v
            WHERE v.[{_single_primary_key(source.via)}] = {alias}.[{source.column}]
        ) AS {source_alias}"""
                )
                continue
            applies.append(
                f"""OUTER APPLY (
            SELECT TOP (1) o.dw_ek_Organisation
            FROM [dim].[Organisation] AS o
            WHERE o.fhir_Organization_id = {alias}.[{source.column}]
            ORDER BY o.dw_is_deleted, o.dw_ek_Organisation DESC
        ) AS {source_alias}"""
            )
        expressions.append(f"COALESCE({', '.join(found)}, {UNKNOWN}) AS {organisation.key_column}")
    return ",\n            ".join(expressions), "\n        ".join(applies)


def candidates_table_sql(cfg: DWKeysConfig) -> str:
    """Create an empty ``#candidates`` with the table's primary-key columns.

    Run without parameters: a temp table created inside a parameterised batch (executed
    via sp_executesql) is dropped when that batch ends.
    """
    return f"""
        SET NOCOUNT ON;
        DROP TABLE IF EXISTS #candidates;
        SELECT TOP (0) {_pk_list(cfg, "f")} INTO #candidates FROM [fhir].[{cfg.table}] AS f;
        CREATE UNIQUE CLUSTERED INDEX [IX_candidates] ON #candidates ({_pk_list(cfg)});
    """


def _pk_list(cfg: DWKeysConfig, alias: str | None = None) -> str:
    prefix = f"{alias}." if alias else ""
    return ", ".join(f"{prefix}[{c}]" for c in cfg.primary_keys)


def _pk_join(cfg: DWKeysConfig, left: str, right: str) -> str:
    return " AND ".join(f"{left}.[{c}] = {right}.[{c}]" for c in cfg.primary_keys)


def candidates_sql(cfg: DWKeysConfig) -> tuple[str, list[str]]:
    """(SQL filling ``#candidates`` with the rows to re-evaluate and SELECTing the count,
    the checkpoint bound to each ``?`` in order).

    One part per change source: the fhir row itself, its borger in dim.Borger (only when
    the table carries borger keys), each column looked up in dim.Organisation, and each
    referenced keyed table a patient, time or organisation is read from. A referenced row's
    ``dw_timestamp_update`` moves when SoF re-merges it or its own key changes, so a full
    load of that table makes every referencing row a candidate. ``>=``, not ``>``: the fhir
    and dim.Borger timestamps and the run start are rounded to whole seconds, so a write in
    the checkpoint's second carries the checkpoint's value.
    """
    table = f"[fhir].[{cfg.table}]"
    pk = _pk_list(cfg, "f")
    parts = [
        (
            f"SELECT {pk} FROM {table} AS f WHERE f.dw_timestamp_update >= ?",
            cfg.checkpoint_fhir,
        )
    ]
    if cfg.patient is not None:
        changed_patients = """SELECT d.fhir_Patient_id FROM [dim].[Borger] AS d
                WHERE d.dw_timestamp_update >= ?"""
        via = cfg.patient.via
        if via is None:
            borger_filter = (
                f"f.[{cfg.patient.column}] IN (\n                {changed_patients}\n            )"
            )
        else:
            borger_filter = f"""f.[{cfg.patient.reference_column}] IN (
                SELECT v.[{_single_primary_key(via)}] FROM [fhir].[{via.table}] AS v
                WHERE v.[{cfg.patient.column}] IN (
                {changed_patients}
                )
            )"""
        parts.append(
            (
                f"""SELECT {pk} FROM {table} AS f
            WHERE {borger_filter}""",
                cfg.checkpoint_borger,
            )
        )
    for column in cfg.dimension_organisation_columns:
        parts.append(
            (
                f"""SELECT {pk} FROM {table} AS f
        WHERE f.[{column}] IN (
            SELECT o.fhir_Organization_id FROM [dim].[Organisation] AS o
            WHERE o.dw_timestamp_update >= ?
        )""",
                cfg.checkpoint_organisation,
            )
        )
    for column, via in cfg.references:
        parts.append(
            (
                f"""SELECT {pk} FROM {table} AS f
        WHERE f.[{column}] IN (
            SELECT v.[{_single_primary_key(via)}] FROM [fhir].[{via.table}] AS v
            WHERE v.dw_timestamp_update >= ?
        )""",
                cfg.checkpoint_organisation,
            )
        )
    union = "\n        UNION\n        ".join(sql for sql, _ in parts)
    sql = f"""
        SET NOCOUNT ON;
        INSERT INTO #candidates ({_pk_list(cfg)})
        {union};
        SELECT COUNT_BIG(*) FROM #candidates;
    """
    return sql, [checkpoint for _, checkpoint in parts]


def batch_bound_sql(cfg: DWKeysConfig, *, from_candidates: bool) -> str:
    """Upper bound on the first primary-key column of the next batch after ``?``; NULL when
    nothing is left."""
    source = "#candidates" if from_candidates else f"[fhir].[{cfg.table}]"
    pk = f"[{cfg.primary_keys[0]}]"
    return f"""
        SELECT MAX(b.{pk}) FROM (
            SELECT TOP ({BATCH_ROWS}) s.{pk} FROM {source} AS s
            WHERE (? IS NULL OR s.{pk} > ?)
            ORDER BY s.{pk}
        ) AS b
    """


def computed_apply_sql(cfg: DWKeysConfig, alias: str = "f") -> str:
    """``CROSS APPLY (...) AS computed``: the lookup's result for the row ``alias``."""
    expressions, applies = lookup_sql(cfg, alias)
    return f"""CROSS APPLY (
            SELECT {expressions}
            FROM (SELECT 1 AS x) AS e
            {applies}
        ) AS computed"""


def differs_sql(cfg: DWKeysConfig, alias: str = "f") -> dict[str, str]:
    """Per written column, the predicate that the row ``alias`` differs from ``computed``."""
    differs = {c: f"{alias}.[{c}] <> computed.[{c}]" for c in key_columns(cfg)}
    if cfg.has_borger:
        # NULL-safe: populationsansvar is NULL without a version.
        differs[POPULATIONSANSVAR] = (
            f"NOT EXISTS (SELECT {alias}.[{POPULATIONSANSVAR}] "
            f"INTERSECT SELECT computed.[{POPULATIONSANSVAR}])"
        )
    return differs


def update_sql(cfg: DWKeysConfig, *, from_candidates: bool) -> str:
    """UPDATE one batch ``(lower, upper]`` of the first primary-key column and SELECT the
    number of rows written.

    Parameters, in order: lower (twice, NULL for the first batch) and upper.
    """
    pk = f"[{cfg.primary_keys[0]}]"
    assignments = ",\n            ".join(f"f.[{c}] = computed.[{c}]" for c in written_columns(cfg))
    changed = "\n           OR ".join(differs_sql(cfg, "f").values())
    join = f"JOIN #candidates AS k ON {_pk_join(cfg, 'k', 'f')}" if from_candidates else ""
    return f"""
        SET NOCOUNT ON;
        UPDATE f
        SET {assignments},
            f.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
        FROM [fhir].[{cfg.table}] AS f
        {join}
        {computed_apply_sql(cfg, "f")}
        WHERE (? IS NULL OR f.{pk} > ?)
          AND f.{pk} <= ?
          AND ({changed});
        SELECT @@ROWCOUNT;
    """


def distribution_sql(cfg: DWKeysConfig, *, from_candidates: bool) -> str:
    """Per key: rows with a found key and with -1, in the table or its candidates.

    On a table with borger keys also the rows with a version but no ``populationsansvar``.
    Per text time source also the rows whose time is present but unparseable, as
    ``time_unparseable_<source>``.
    """
    parts = []
    for c in key_columns(cfg):
        parts += [
            f"COALESCE(SUM(CASE WHEN f.[{c}] > 0 THEN 1 ELSE 0 END), 0) AS [{c}_found]",
            f"COALESCE(SUM(CASE WHEN f.[{c}] = {UNKNOWN} THEN 1 ELSE 0 END), 0) AS [{c}_minus1]",
        ]
    if cfg.has_borger:
        parts.append(
            f"COALESCE(SUM(CASE WHEN f.[dw_sk_Borger] > 0 AND f.[{POPULATIONSANSVAR}] IS NULL "
            f"THEN 1 ELSE 0 END), 0) AS [{POPULATIONSANSVAR}_null_with_version]"
        )
    columns, applies = _time_columns(cfg, "f")
    for column, time in zip(columns, cfg.times, strict=True):
        if time.is_text:
            parts.append(
                f"COALESCE(SUM(CASE WHEN NULLIF({column}, N'') IS NOT NULL "
                f"AND ({time_value(column, is_text=True)}) IS NULL THEN 1 ELSE 0 END), 0) "
                f"AS [time_unparseable_{time.label}]"
            )
    join = f"JOIN #candidates AS k ON {_pk_join(cfg, 'k', 'f')}" if from_candidates else ""
    return f"SELECT {', '.join(parts)} FROM [fhir].[{cfg.table}] AS f {join} {' '.join(applies)}"


def fhir_watermark_sql(cfg: DWKeysConfig) -> str:
    return (
        "SELECT CONVERT(NVARCHAR(50), MAX(dw_timestamp_update), 121) " f"FROM [fhir].[{cfg.table}]"
    )


def organisation_read_bound(started_at: str | None) -> str | None:
    """The run start less :data:`ORGANISATION_READ_MARGIN`, in the checkpoint's text form."""
    if started_at is None:
        return None
    bound = datetime.fromisoformat(started_at[:19]) - ORGANISATION_READ_MARGIN
    return bound.isoformat(sep=" ")


def resolve_scope(mode: str, checkpoints: dict[str, str | None]) -> tuple[bool, str | None]:
    """(full table?, reason) for a run mode and the stored checkpoints.

    A full pass is taken in ``full_load`` mode and whenever a checkpoint is missing: a
    delta needs every source's watermark, or rows changed before the first run are missed.
    """
    if mode == "full_load":
        return True, "full_load"
    if mode != "delta":
        raise ValueError(f"mode {mode!r} is not supported; use 'delta' or 'full_load'")
    missing = [name for name, value in checkpoints.items() if value is None]
    if missing:
        return True, f"missing checkpoint: {', '.join(missing)}"
    return False, None


def run_dw_keys(
    cursor: Any,
    conn: Any,
    cfg: DWKeysConfig,
    *,
    full: bool,
    checkpoints: dict[str, str | None],
    log: Any,
) -> dict[str, Any]:
    """Re-evaluate the keys of the table (or its candidates) in primary-key batches.

    Counts found keys and -1 per key column among the rows evaluated, and logs a warning
    for the -1s: a reference the dimensions do not have, or a row without a time.
    """
    candidates: int | None = None
    if not full:
        sql, bound_checkpoints = candidates_sql(cfg)
        cursor.execute(candidates_table_sql(cfg))
        conn.commit()
        cursor.execute(sql, [checkpoints[name] for name in bound_checkpoints])
        candidates = int(cursor.fetchone()[0])
        conn.commit()
        log.info("%s: %d candidate rows", cfg.table, candidates)

    bound = batch_bound_sql(cfg, from_candidates=not full)
    update = update_sql(cfg, from_candidates=not full)
    lower: Any = None
    written = batches = 0
    if candidates != 0:
        while True:
            cursor.execute(bound, (lower, lower))
            row = cursor.fetchone()
            upper = row[0] if row else None
            if upper is None:
                break
            cursor.execute(update, (lower, lower, upper))
            written += int(cursor.fetchone()[0] or 0)
            conn.commit()
            batches += 1
            lower = upper
    log.info("%s: %d rows written in %d batch(es)", cfg.table, written, batches)

    distribution = None
    if candidates != 0:
        cursor.execute(distribution_sql(cfg, from_candidates=not full))
        names = [d[0] for d in cursor.description]
        distribution = dict(zip(names, (int(v or 0) for v in cursor.fetchone()), strict=True))
        unknown = {
            c: distribution[f"{c}_minus1"] for c in key_columns(cfg) if distribution[f"{c}_minus1"]
        }
        if unknown:
            sources = key_sources(cfg)
            log.warning(
                "%s: key -1 among the rows evaluated: %s",
                cfg.table,
                ", ".join(f"{c}={n} ({sources[c]})" for c, n in unknown.items()),
            )
        for time in cfg.times:
            unparseable = distribution.get(f"time_unparseable_{time.label}")
            if unparseable:
                log.warning(
                    "%s: %d rows evaluated with a %s that cannot be parsed",
                    cfg.table,
                    unparseable,
                    time.label,
                )

    cursor.execute(fhir_watermark_sql(cfg))
    row = cursor.fetchone()
    return {
        "candidates": candidates,
        "rows_written": written,
        "batches": batches,
        "distribution": distribution,
        "fhir_watermark": row[0] if row else None,
    }
