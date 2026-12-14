-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261208_02_reset_dim_kontoplan_dso_checkpoint
--
-- dim.Kontoplan took f1-f3, d1, g1 and their texts from a hovedkonto the account
-- does not have, or from none, and gets new columns in
-- 20261208_02_dim_kontoplan_kolonner.
-- dim_Kontoplan rebuilds every account from the archives on each run, so its next
-- run corrects staging and stamps dw_timestamp_update on every row it changes.
-- It needs no checkpoint reset: it does not read its own checkpoint.
--
-- dso_sync_dim_kontoplan copies the rows whose dw_timestamp_update is newer than
-- its checkpoint in meta.DFMState (scope dso). This migration deletes that
-- checkpoint, so the next sync after the next dim_Kontoplan run copies every row
-- to DSO, also a row that dim_Kontoplan did not change. The sync writes the
-- checkpoint again after that run.
--
-- The DSO sync keeps its checkpoints in the staging database. The same folder runs
-- on DSO, where meta.DFMState may be missing (hence the OBJECT_ID guard) and holds
-- no sync checkpoints when it exists.
--
-- Idempotent: a repeated DELETE on an empty set is a no-op.
-- ============================================================================

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
BEGIN
    DELETE FROM [meta].[DFMState]
    WHERE [scope] = 'dso'
      AND [target_type] = 'dimension'
      AND [schema_name] = 'dim'
      AND [table_name] = 'Kontoplan';
END
GO
