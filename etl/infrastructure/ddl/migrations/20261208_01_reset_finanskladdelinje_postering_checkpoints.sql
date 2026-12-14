-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261208_01_reset_finanskladdelinje_postering_checkpoints
--
-- 20261202_01_arc_omkostningssted_hierarki_blad_noegle rebuilds
-- arc.sydax_omkostningssted_hierarki on blad_noegle, and the readers now pick one
-- path per max_OmkostningsstedId. The old archive kept a row for every
-- OmkostningsstedHierarkiId the RDW had delivered, so an existing line in
-- fct.Finanskladdelinje or fct.Postering can hold an outdated path for its
-- omkostningssted, and with it the wrong dw_ek_Okosted. Both deltas select a row
-- only when its own archive row changes, so those rows are never derived again
-- without a reset.
--
-- This migration deletes every checkpoint the two chains filter on, in
-- meta.DFMState (scope staging), so both chains are rebuilt in full:
--   * dimension / dim / Finanskladde, dimension / dim / Finanskladdelinje and
--     fact / fct / Finanskladdelinje. pre_stg_Finanskladdelinje_sydax filters
--     arc.sydax_finanskladdelinje by the MIN of the three; without them, it
--     re-derives every line.
--   * dimension / dim / Postering and fact / fct / Postering.
--     pre_stg_Postering_sydax filters arc.sydax_finanspostering by the MIN of the
--     two; without them, it re-derives every posting.
-- The MERGEs in fct_Finanskladdelinje and fct_Postering update dw_ek_Okosted on
-- the existing rows and stamp dw_timestamp_update, so the DSO sync carries the
-- change.
--
-- When 20261207_01_reset_kreditortrans_relation_postering_checkpoints runs in
-- the same deployment, both delete the Postering checkpoints before the next run,
-- and Postering is rebuilt once.
--
-- erp_daily_dfm_job refills the hierarchy archive before both pre_stg assets, so
-- the next ordinary run rebuilds the two chains on the new archive. Run neither
-- chain on its own before that: on the empty archive the full rebuild gives
-- every fact row dw_ek_Okosted = -1 and then moves the checkpoints past them.
-- Each dim and fct asset writes its checkpoint again after its next successful
-- run.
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
            ([target_type] = 'dimension' AND [schema_name] = 'dim'
             AND [table_name] IN ('Finanskladde', 'Finanskladdelinje', 'Postering'))
         OR ([target_type] = 'fact'      AND [schema_name] = 'fct'
             AND [table_name] IN ('Finanskladdelinje', 'Postering'))
      );
END
GO
