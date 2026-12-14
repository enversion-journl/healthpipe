<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# DQA remediation runbook

Four assets fix problems the weekly DQA checks detect. All mutate production data
and take a `dry_run` flag. An operator triggers them, except `dqa_arc_remediation`,
which also runs automatically for MySupply after its weekly check (see its section
below). When you run one by hand, **always run `dry_run: true` first** and review the
counts.

| Asset / job | Fixes | Detected by |
|---|---|---|
| `dqa_remediation_replay` | Dangling FHIR references; arc rows never posted/delete-propagated | `referential_integrity` + `archive_fhir_reconciliation` |
| `dqa_fhir_server_cleanup` | Flat rows whose resource was deleted on the FHIR server | `fhir_server_reconciliation` (`stale_in_flat`); on child-grain tables (key not the resource id alone, e.g. `fhir.Encounter_Location`) `sof_view_reconciliation` (`stale_parent_deleted`) |
| `dqa_patient_delete_propagation` | Patient rows deleted in arc with no active CPR sibling | `patient_arc_integrity` (`delete_mismatch`) |
| `dqa_arc_remediation` | `arc.*` keys of IFDB and MySupply: replays keys missing or soft-deleted in arc, soft-deletes keys gone from the source | `source_archive_reconciliation` (`missing_in_arc`, `vanished_not_marked_deleted`, `present_but_marked_deleted`, all captured to the queue) |

`patient_arc_integrity`'s **`kept_deleted_dup`** (fhir kept a deleted PATIENT_ID
while an active CPR sibling exists — the person is *alive* under another id) is
**not** a cleanup: it's auto-captured to `dqa.RemediationQueue` and fixed by the
**patient replay** (`dqa_remediation_replay_job`, `entity=ifdb_patient`), which
re-dedups the CPR and re-points fhir to the active id. Soft-deleting it would
wrongly retire a live patient.

Both detectors run in **`dqa_fhir_weekly_job`**, triggered by the
`dqa_fhir_after_etl` sensor after Saturday's FHIR pipeline settles (see the
"Orchestration & scheduling" section of the DQA README). Review its results
(or `dqa.Results` / `dqa_summary`) before remediating.

---

## When to run (after which assets)

The flat tables and the FHIR server must reflect a **settled** state first, so
remediate **after the daily FHIR pipeline has completed** for the period you care
about:

```
ifdb_dfm_daily_job                (Oracle → arc → FHIR server posts →
        │                          SQL-on-FHIR projection + DSO sync → flat fhir.*)
        │
        ▼
dqa_fhir_weekly_job               (detection: referential_integrity + fhir_server_reconciliation
        │                          + sof_view_reconciliation)
        │
        ▼
►  dqa_remediation_replay_job / dqa_fhir_server_cleanup_job / dqa_patient_delete_propagation_job  ◄  (operator, dry_run first)
```

- **`dqa_remediation_replay`** — run after `dqa_fhir_weekly_job` has populated
  `dqa.RemediationQueue`, **and** after a recent `ifdb_dfm_daily_job` so the
  *surviving* parent (e.g. the kept Organization) already exists on the FHIR
  server. The replay itself runs `fhir_server_<entity>_dfm` (ids) + SOF + DSO, so
  don't run it concurrently with the daily pipeline for the same entity.
- **`dqa_fhir_server_cleanup`** — run after `ifdb_dfm_daily_job` so the flat
  tables are current (newly-posted resources projected). It only ever *soft-deletes*
  rows whose id is **gone** from the server, so not-yet-projected resources don't
  affect it — but acting on a settled state avoids confusion. **Do not run it
  concurrently with the FHIR pipeline** (`ifdb_dfm_daily_job`) for the same
  resource: it snapshots the server's live
  ids first, then soft-deletes flat rows missing from that snapshot. As a safeguard
  it only ever acts on rows whose `dw_timestamp_insert` predates the snapshot, so a
  resource created *after* the snapshot and projected mid-run can't be wrongly
  retired — but running on a settled state is still the right habit.

---

## `dqa_remediation_replay_job` — replay dangling references

Re-runs the child transform so its references re-resolve to the surviving parent,
then reprojects SOF/DSO and flips the queue rows to `resolved`.

Launchpad config (Dagster UI → Jobs → `dqa_remediation_replay_job`):

```yaml
ops:
  dqa_remediation_replay:
    config:
      entity: "ifdb_encounter"   # ifdb_encounter | ifdb_episode_of_care | ifdb_patient
      dry_run: true              # flip to false to execute
      # max_keys: 100000         # abort above this (systemic spike)
      # run_sof_dso: true        # also reproject SOF + DSO (default true)
      # mark_resolved: true      # re-check + flip status after (default true)
      # unresolvable_after: 3    # flip to 'unresolvable' after this many failed attempts
```

It **re-checks and updates `dqa.RemediationQueue` status itself**. A key still
failing after `unresolvable_after` (default 3) replay attempts flips to
`status='unresolvable'`: it leaves the feeder views (`pending`-only), so it
isn't replayed forever, but stays visible in `dqa.RemediationQueue` for the
operator. Re-detection by the weekly check does **not** reopen it (the capture
only reopens `resolved` keys). After fixing the root cause, retry with:

```sql
UPDATE dqa.RemediationQueue
SET status = 'pending'
WHERE status = 'unresolvable'
  AND replay_entity = '<entity>';
```

Full recipe (feeder views, what each step does):
`docs/implementation/dfm_operations_guide.md` → "Replay DQA-flagged dangling
references".

### What feeds the queue for an entity

Two weekly checks enqueue keys for `ifdb_encounter` / `ifdb_episode_of_care`
(`source_key == OBJECT_ID == ReplaySpec.filter_column`):

- **`referential_integrity`** — `reference_column` = the dangling FK column. After
  replay it re-checks the **full** violation predicate the check uses (dangling
  reference, plus the NULL/sentinel branch for `FK-Required` edges) and resolves
  only if that condition has cleared — a required FK that is still NULL after
  replay stays `pending` (`still dangling after replay`), it is not optimistically
  resolved.
- **`archive_fhir_reconciliation`** (`capture_replay=True` on these subjects) —
  `reference_column = 'archive_fhir_reconciliation'`. Captures arc keys that are
  **`missing_in_target`** (never posted) plus **arc-deleted `delete_status_mismatch`**
  (arc `DELETED=1` but the flat row is still active — the delete never propagated).
  The reverse mismatch (arc active, flat deleted) is **not** captured — it can be a
  deliberate FHIR-server delete, not an arc gap. Replaying posts/tomb-stones the
  keys; the recheck resolves these optimistically (the next weekly check re-captures
  if anything is still broken). **Not** enabled for `patient` — its reconciliation
  keys on CPR, which is not the replay filter column (`PATIENT_ID`).

> **Large historical backlog.** The capture aborts above `DQA_REMEDIATION_MAX_KEYS`
> (default 100 000): instead of enqueuing it writes an `overflow` marker and logs an
> error, because a spike that large is systemic — exactly the "soft-deletes were
> never extracted" backlog. To drain it deliberately, raise the capture guard **and**
> the replay's `max_keys` config (so it processes), then run off-hours — the replay
> re-posts that many encounters through `fhir_server_*_dfm` + SOF + DSO.

Two ways to raise the **capture** guard:

- **Per-run (preferred for a one-off)** — every DQA check takes an optional
  `max_keys` run config (`DqaCheckConfig`) that overrides the guard for that run
  only, no container restart. Re-run the check (e.g. `dqa_fhir_weekly_job`) with,
  in the Launchpad:

```yaml
ops:
  dqa_fhir_encounter_weekly_fhir_encounter__archive_fhir_reconciliation__vs_arc:
    config:
      max_keys: 300000
```

The op key is `dqa_<subject>_<cadence>_<full_check_name>` (it is **not**
branch-postfixed — only asset keys are). `max_keys` only affects checks that
enqueue (`archive_fhir_reconciliation` w/ `capture_replay`, `source_archive_reconciliation` w/ `capture_remediation`,
`referential_integrity`, `patient_arc_integrity`); it's a no-op elsewhere.

- **Persistent** — set the env var `DQA_REMEDIATION_MAX_KEYS` on the code-location
  container (raises the default for every run until changed).

---

## `dqa_fhir_server_cleanup_job` — soft-delete server-deleted rows

Stages the FHIR server's live resource ids once and sets `dw_is_deleted = 1` on the
stale active flat rows. One entity can cover several flat tables at different
grains — `encounter` cleans **both** `fhir.Encounter` and `fhir.Encounter_Location`
in one atomic run.

Wired entities are listed in `_ENTITIES` in
`etl/dqa/remediation/fhir_server_cleanup.py` together with the flat tables each
one cleans — for example `encounter` (→ `fhir.Encounter` + `fhir.Encounter_Location`)
and `care_plan` (→ `fhir.CarePlan` + `fhir.CarePlan_Activity`). The cleanup does not
depend on a replay pipeline, so it also covers resources without a `ReplaySpec`.

Launchpad config (Dagster UI → Jobs → `dqa_fhir_server_cleanup_job`):

```yaml
ops:
  dqa_fhir_server_cleanup:
    config:
      entity: "encounter"        # valid values are listed in the field description in Launchpad
      dry_run: true              # flip to false to execute
      # max_rows: 100000         # abort if a target table exceeds this (systemic)
```

`dry_run: true` reports `would_soft_delete` per table and makes no changes. Unlike
the replay, this asset does **not** re-check — confirm afterwards by re-running the
`fhir_server_reconciliation` check, or `sof_view_reconciliation` for a child-grain
table (or `dqa_fhir_weekly_job`). `stale_in_flat` of `fhir_server_reconciliation` and
`stale_parent_deleted` of `sof_view_reconciliation` should drop to 0; the cleanup does
not touch `stale_child_gone`.

Soft-delete is reversible (`dw_is_deleted = 0`). Consumers of `fhir.Encounter` /
`fhir.Encounter_Location` must filter `dw_is_deleted` (or join to the active parent),
or the soft-deleted rows still appear.

**Propagation to DSO.** The soft-delete also bumps `dw_timestamp_update`
(`= SYSUTCDATETIME()`, UTC) — the DSO-sync watermark — so the next DSO-sync delta carries
the `dw_is_deleted = 1` to the DSO copy. (It deliberately does **not** touch
`last_updated`, which mirrors the FHIR server's `meta.lastUpdated`.) Rows
soft-deleted by an **earlier** cleanup run, before this watermark bump existed,
won't have propagated — re-stamp them once with a one-off `UPDATE` on DSA that
sets `dw_timestamp_update = SYSUTCDATETIME()` on the affected `dw_is_deleted = 1`
rows older than a chosen cutoff (the previously referenced
`backfill_dw_timestamp_update_after_cleanup.sql` was never committed), then let
the next DSO-sync pick them up.

---

## `dqa_patient_delete_propagation_job` — soft-delete fully-deleted patients

For `fhir.Patient` rows whose kept `ifdb_patient_id` is deleted in **arc**
(`SLETTET=1`) **and** the CPR has no active sibling (the whole person is gone), but
`dw_is_deleted` was never set. Source of truth is arc, not the FHIR server — so it's
separate from `dqa_fhir_server_cleanup`.

```yaml
ops:
  dqa_patient_delete_propagation:
    config:
      dry_run: true              # flip to false to execute
      # max_rows: 100000
```

It deliberately skips `kept_deleted_dup` (active sibling) — those go to the patient
replay, not here. Confirm afterwards by re-running `patient_arc_integrity`. Like the
FHIR-server cleanup, it bumps `dw_timestamp_update` (not `last_updated`) so the
soft-delete propagates to DSO on the next sync; rows from earlier runs need the
same one-off re-stamp described under `dqa_fhir_server_cleanup` above.

---

## `dqa_arc_remediation_job` — replay and soft-delete for the arc sources

Fixes all three findings of `source_archive_reconciliation` for an arc source with
`ArchiveSource.remediation` (IFDB and MySupply). The weekly check captures each kind to
`dqa.RemediationQueue` under its own `reference_column`:

| `reference_column` | Finding |
|---|---|
| `source_archive_reconciliation` | `missing_in_arc` |
| `source_archive_reconciliation_vanished` | `vanished_not_marked_deleted` |
| `source_archive_reconciliation_present_but_marked_deleted` | `present_but_marked_deleted` |

One run handles one entity. For a source with `ArchiveSource.auto_remediation`
(MySupply) the sensor `dqa_arc_mysupply_remediation_after_check` runs it for every
entity after the weekly check: when a `dqa_arc_mysupply_weekly_job` run that
`dqa_arc_mysupply_after_archive` started succeeds, it requests one
`dqa_arc_remediation_job` run per entity, with replay and soft-delete and no dry run.
A failed check run, one you start by hand, or a re-execution of a check run triggers
nothing: the keys stay pending for the next week, unless you run the remediation by
hand (`dry_run: true` first). IFDB is operator-triggered only.

Each run looks the pending keys up in the source and in arc
**now**, in IN-list chunks (`ArchiveSource.in_list_chunk_size`), and never copies the
whole source:

- **replay** — a key in the source that is missing from arc or soft-deleted there is
  re-extracted in ids mode (`ext_*` + `arc_*` child runs, `advance_checkpoint=false`).
  The archive merge's `revive_soft_deleted` clears `dw_is_deleted`. Each key is then
  re-checked; a key still missing or deleted bumps `attempts` and turns
  `unresolvable` after `unresolvable_after` (default 3).
  A composite merge key (e.g. Location's `OBJECT_ID, PERIOD_START`) is queued as its
  parts joined by `" | "` and replayed through its first column, so every row of that
  value is re-merged. A join extract filters on the alias-qualified column
  (`l.OBJECT_ID`). A full-load table's check queues only vanished keys, because its
  next load heals the rest.
- **soft_delete** — a key gone from the source but active in arc gets
  `dw_is_deleted = 1`.
- a key whose state changed since the check is marked `resolved` without being
  touched.

The run refuses when:

- (before anything changes) the queue holds an `overflow` marker for the entity: the
  check found more keys of one kind than the capture guard
  (`DQA_REMEDIATION_MAX_KEYS`, default 100 000) allows, so the queue is incomplete.
  Investigate the gap; to queue the keys anyway, rerun the entity's check with a
  higher `max_keys` in its run config.
- (before anything changes) the source table has no rows, which would send every
  queued key to soft-delete.
- another active run (from the last 24 hours, in any code location) writes the
  entity's `ext_*`/`arc_*` replay assets, e.g. `erp_daily_dfm_job` or
  `mysupply_archive_job`, or remediates the same entity. The run checks this before
  its first change and again before each replay chunk, and stops before the next
  change. Its own replay chunks do not count. A full-load entity has no replay
  assets, so for it only a remediation of the same entity counts.

Every refusal fails the run with the reason in its log; the keys it has not yet
handled stay pending. When the check finds 0 keys of a kind, it clears that kind's
`overflow` marker, so a drained backlog does not keep the automatic run failing.

Before a manual run, review the dry run's `to_replay` and `to_soft_delete` counts.

```yaml
ops:
  dqa_arc_remediation:
    config:
      entity: "arc_mysupply_statistic_invoice_line"   # or e.g. arc_ifdb_location
      dry_run: true          # flip to false to execute
      # replay: true
      # soft_delete: true
```

Confirm afterwards by re-running the entity's check (`dqa_arc_ifdb_weekly_job` or
`dqa_arc_mysupply_weekly_job`, or its anchor alone). Soft-delete stays in the archive:
the MySupply DWH assets do not filter on `dw_is_deleted`. A row that IFDB itself marks
deleted (`DELETED = 1`) reaches FHIR through the normal delta. A row hard-deleted in IFDB
is soft-deleted only in the archive (`dw_is_deleted = 1`, while `DELETED` stays 0), and
that does not reach FHIR on its own: the FHIR transforms (e.g. Encounter, EpisodeOfCare)
take the delete status from `DELETED`.
The source's daily job (`ifdb_dfm_daily_job` or `erp_daily_dfm_job`) writes the
entity's ext/arc tables too. The run refuses while it is active (for a full-load
entity, see above), but the daily job does not wait for a remediation that is already
running, so start a manual run outside the daily job's window.
