<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Archive MERGE Options

Reference for `ArchiveMergeConfig` flags that control how `ext.*` → `arc.*` MERGE statements behave.

## Strategies

| `strategy` | SQL pattern | Use case |
|---|---|---|
| `"upsert"` (default) | `MERGE ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED BY TARGET THEN INSERT` | Source has a stable primary key. Rows are inserted or updated. |
| `"insert_only"` | `INSERT INTO ... SELECT ... FROM ext` | Append-only snapshots (e.g. daily inventory full-loads where each run adds a new snapshot). |

## Delete Detection

| Flag | Effect |
|---|---|
| `detect_deletes=False` (default) | No `WHEN NOT MATCHED BY SOURCE` clause. Rows that disappear from the source stay as-is in the archive. |
| `detect_deletes=True` | Adds `WHEN NOT MATCHED BY SOURCE THEN UPDATE SET [dw_is_deleted] = 1`. Rows in `arc` that are absent from `ext` are soft-deleted. |

**Safety guard**: delete detection requires that `ext` contains the *complete* set of current rows. A delta extract only contains changed rows — flagging everything else as deleted would be wrong. The MERGE engine therefore disables `detect_deletes` at runtime unless one of these is true:

- `run_config.mode == "full_load"` — the operator explicitly requested a full extraction.
- `upstream_is_full_load=True` on `ArchiveMergeConfig` — the extract asset *always* does a full load regardless of `RunModeConfig.mode` (e.g. `ext_location_ifdb` always extracts all rows from `IFDB.LOCATION`).

When disabled, a warning is logged:
```
Delete detection disabled — mode='delta' and upstream_is_full_load=False;
NOT MATCHED BY SOURCE would incorrectly flag rows.
```

### `upstream_is_full_load`

Set this to `True` when the upstream extract is unconditionally a full load — i.e. it always writes the complete current state of the source to `ext.*`, regardless of what `RunModeConfig.mode` says.

This decouples the archive's delete-detection logic from the orchestrator's run mode. Without it, a `period_orchestrator` run with `mode=period` or the default `mode=delta` would suppress delete detection even though the extract is complete.

| `upstream_is_full_load` | `run_config.mode` | `detect_deletes` on config | Effective? |
|---|---|---|---|
| `False` | `delta` | `True` | **No** (disabled, warning logged) |
| `False` | `full_load` | `True` | Yes |
| `True` | `delta` | `True` | Yes |
| `True` | `period` | `True` | Yes |
| any | any | `False` | No (not configured) |

## Update-Only-On-Change Guard

| Flag | Effect |
|---|---|
| `update_only_on_change=False` (default) | Every matched row gets an UPDATE, even if all column values are identical. |
| `update_only_on_change=True` | Adds an `AND (...)` condition to `WHEN MATCHED` that checks each non-key column with NULL-safe comparison. Only rows with actual data changes are updated. |

The generated condition uses `ISNULL(NULLIF(...))` for NULL-safe comparison:

```sql
WHEN MATCHED AND (
    ISNULL(NULLIF(tgt.[col1], src.[col1]),
           NULLIF(src.[col1], tgt.[col1])) IS NOT NULL
    OR ...
) THEN UPDATE SET ...
```

**When to use**: any table where the source frequently re-sends unchanged rows (e.g. full-load tables). Avoids unnecessary UPDATE writes, transaction log, and `dw_timestamp_update` churn.

**Performance impact**: negligible. The comparison runs on rows already fetched by the MERGE join — in-memory column comparison is far cheaper than the I/O saved by skipping unnecessary writes.

## First-Load Bulk Insert

| Flag | Effect |
|---|---|
| `enable_bulk_insert_on_first_load=False` (default) | Every run uses the normal MERGE, including the initial load into an empty `arc` table. |
| `enable_bulk_insert_on_first_load=True` | When the `arc` target is **empty**, the initial load bypasses the MERGE and drains `ext` with a batched, self-consuming `DELETE ... OUTPUT ... INTO` loop. Once `arc` has rows, every subsequent run uses the normal MERGE. |

On a cold first load the MERGE degenerates to all-INSERT, but still pays for the `OUTPUT $action` table-variable tracking and the per-row `update_only_on_change` comparison — which makes the first load of very large tables extremely slow. The fast path emits, per batch:

```sql
DELETE TOP (200000) FROM [ext].[<table>]
OUTPUT deleted.<cols>,
       CAST(SYSUTCDATETIME() AS datetime2(0)), CAST(SYSUTCDATETIME() AS datetime2(0))
  INTO [arc].[<table>] (<cols>, [dw_timestamp_insert], [dw_timestamp_update]);
```

run in a loop that commits per batch until 0 rows remain. It drains the disposable `ext` heap in O(n) (no index needed — `DELETE TOP` scans allocation order and the heap shrinks each batch), keeps the transaction log bounded (per-batch commit), and is restartable: a mid-load failure leaves committed batches in `arc`, and a rerun sees a non-empty target and falls back to the MERGE for the remainder.

**Safety — opt-in only.** The fast path inserts `ext` rows directly, so it relies on them being unique on `merge_keys`; otherwise the `arc` primary key is violated. Enable it only for sources where that uniqueness is guaranteed (e.g. MySupply invoice tables, where `id` is the source's INT primary key). Tables without the flag always take the safe MERGE path, even on an empty target.

**Interaction with delete detection.** On an empty target there is nothing to soft-delete, so the fast path skips the delete-detection gates entirely. Subsequent (non-empty) runs use the normal MERGE with `detect_deletes` as configured.

**Requires `strategy="upsert"` with non-empty `merge_keys`.** The flag has no effect on `insert_only` archives (which already append via a plain `INSERT ... SELECT`).

## Soft Delete Column

`soft_delete_column` (default `"dw_is_deleted"`) controls which column is set to `1` when `detect_deletes=True`. The target `arc` table must have this column defined as `BIT NOT NULL DEFAULT 0`.

## Source Delete Column

| Flag | Effect |
|---|---|
| `source_delete_column=None` (default) | No source-side delete detection. |
| `source_delete_column="<column>"` | Reads the named column from the source row to set `soft_delete_column` on both UPDATE and INSERT. |
| `source_delete_values=("<value>", ...)` | Replaces the default rule: only the listed values mark a row deleted. Requires `source_delete_column`. |

Unlike `detect_deletes` (which soft-deletes rows via `NOT MATCHED BY SOURCE` when the row disappears from a full-load extract), `source_delete_column` detects deletes **per-row** using an explicit flag column in the source data. This works with delta extracts because the source system provides the deletion status as a column value.

By default the generated SQL evaluates:
```sql
CASE WHEN src.[<source_delete_column>] IS NULL THEN 0
     WHEN TRY_CONVERT(float, CAST(src.[<source_delete_column>] AS nvarchar(4000))) = 0 THEN 0
     ELSE 1 END
```

A row is not deleted when the column is NULL or converts to the number 0 (`0`, `0.00`, `'0.0'`, `''`). Any other value marks it deleted, so a flag (`bit`, `int`, `decimal` or text) and a deletion timestamp such as `DeletedTime` both work. A text flag (`'Y'`/`'N'`), a status code (`'A'`/`'D'`) and a decimal comma (`'0,0'`) mark every row deleted under the default rule; set `source_delete_values` for them.

`source_delete_values` lists the values that mean "deleted". When it is set, it replaces the default rule, and the generated SQL evaluates:
```sql
CASE WHEN CAST(src.[<source_delete_column>] AS nvarchar(4000)) IN (N'<value>', ...) THEN 1 ELSE 0 END
```

Any other value, NULL included, means "not deleted". The comparison uses the source column's collation (the database collation for a non-text column), so it ignores case under a `_CI_` collation. Examples: `("Y",)` for a `Deleted` text flag, `("N",)` for an `Active` text flag, `("0",)` for an `Active` `bit` column and `("D",)` for a status code. A fixed date for "not deleted" (`1900-01-01`) cannot be expressed this way: leave `source_delete_column` unset for such a column and derive the flag downstream.

This expression is applied in both the `WHEN MATCHED THEN UPDATE SET` and `WHEN NOT MATCHED BY TARGET THEN INSERT` clauses. With `update_only_on_change=True` the change guard also compares it with the archived `soft_delete_column`, so a matched row updates when only its deletion status differs.

The two delete mechanisms can be combined on the same table: on a full-load source, `detect_deletes=True` marks rows that disappear from the extract, and `source_delete_column` sets the flag for every row that is present. A row that was hard-deleted and comes back is therefore un-deleted, even when none of its columns changed.

## Revive Soft-Deleted Rows

`revive_soft_deleted=True` sets `soft_delete_column` to `0` on every matched row, and with `update_only_on_change=True` the change guard treats a set flag as a change. It is for an archive whose flag is set by something other than the merge, such as `dqa_arc_remediation`: a row the extract delivers exists in the source, so it must not stay soft-deleted.

`detect_deletes=True` clears the flag the same way, but only when the source is complete (`mode="full_load"` or `upstream_is_full_load=True`), because the merge turns delete detection off otherwise. `revive_soft_deleted` clears it on every run and never marks a row deleted. It cannot be combined with `source_delete_column`, which already sets the flag on every matched row.

## Example Configurations

**Delta source, no deletes** (encounter):
```python
ArchiveMergeConfig(
    ...,
    strategy="upsert",
    detect_deletes=False,
)
```

**Full-load source, soft deletes + change guard** (location):
```python
ArchiveMergeConfig(
    ...,
    strategy="upsert",
    update_only_on_change=True,
    detect_deletes=True,
    soft_delete_column="dw_is_deleted",
    upstream_is_full_load=True,
)
```

**Append-only snapshot** (daily inventory):
```python
ArchiveMergeConfig(
    ...,
    strategy="insert_only",
)
```
