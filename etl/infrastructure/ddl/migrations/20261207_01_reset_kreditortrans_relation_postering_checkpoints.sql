-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261207_01_reset_kreditortrans_relation_postering_checkpoints
--
-- 20261202_02_arc_kreditortrans_relation_ref_vendtransid drops
-- arc.sydax_finanspostering_kreditortrans_relation, and
-- staging_infra_source_sydax recreates it empty, keyed on ref_VendTransId. The
-- checkpoints survive the drop, so a delta run would refill the bridge only for
-- the extract lookback. Older postings would keep the kreditor the old key gave
-- them in fct.Postering and dim.Postering, and lose it whenever they are
-- re-derived, because the bridge has no row for them.
--
-- This migration deletes three checkpoints in meta.DFMState (scope staging):
--   * archive / arc / sydax_finanspostering_kreditortrans_relation. The bridge
--     extract reads it as its lower bound; without it, the extract reads the
--     whole bridge from SydAX and the archive loads every row. The row belongs
--     to the bridge alone, so no other SydAX table is reloaded.
--   * dimension / dim / Postering and fact / fct / Postering.
--     pre_stg_Postering_sydax filters arc.sydax_finanspostering by the MIN of
--     the two; without them, it re-derives every posting from the archives. The
--     MERGEs in dim_Postering and fct_Postering update the kreditor on the
--     existing rows and stamp dw_timestamp_update, so the DSO sync carries the
--     change.
--
-- erp_daily_dfm_job runs the bridge archive before pre_stg_Postering_sydax, so
-- the next ordinary run rebuilds both. The bridge's flow_start row is rewritten
-- before every extract and is left alone. Each asset writes its checkpoint
-- again after its next successful run.
--
-- Idempotent: a repeated DELETE on an empty set is a no-op. The same folder runs
-- on DSO, where meta.DFMState may be missing (hence the OBJECT_ID guard) and
-- holds no staging checkpoints when it exists.
-- ============================================================================

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
BEGIN
    DELETE FROM [meta].[DFMState]
    WHERE [scope] = 'staging'
      AND (
            ([target_type] = 'archive'   AND [schema_name] = 'arc'
             AND [table_name] = 'sydax_finanspostering_kreditortrans_relation')
         OR ([target_type] = 'dimension' AND [schema_name] = 'dim'
             AND [table_name] = 'Postering')
         OR ([target_type] = 'fact'      AND [schema_name] = 'fct'
             AND [table_name] = 'Postering')
      );
END
GO
