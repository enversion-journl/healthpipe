-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- fhir.Encounter_Location: the next run is a full load, so the rows for
-- encounters without a ward stay are marked deleted.
--
-- encounter_location_view uses forEach: an encounter without a ward stay gives
-- no row. A delta touches the existing rows with a blank location_id for such
-- encounters only when the encounter itself changes. A full load marks every
-- live row deleted and resurrects what the view returns today, so the blank
-- rows end with dw_is_deleted = 1.
--
-- The checkpoint (meta.DFMState: fhir / Encounter_Location) is set to NULL with
-- meta.usp_dfm_reset. NULL is a true full load (partition_start is None), not a
-- delta from 1900 with one lookup per encounter - the same path as
-- 20260813a_borger_checkpoint_null_and_protection_flag. The full load sets
-- dw_timestamp_update on every live row, so the next DSO sync of
-- fhir_encounter_location copies the whole table once.
--
-- ORDER: full_infrastructure_setup and the daily DFM SoF job both PUT the new
-- ViewDefinition (fhir_sof_infrastructure) before the projection. A full load
-- against the old view resurrects the blank rows; the checkpoint must then be
-- reset again.
--
-- The file runs on both databases, but the DFM state lives on staging. The
-- reset is guarded on the checkpoint existing (the asset has run here), so it
-- is a no-op on DSO and on a database where the asset's first run is a full
-- load anyway.
-- ============================================================================
SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[meta].[usp_dfm_reset]', 'P') IS NULL
    THROW 50013,
        N'meta.DFMState findes, men meta.usp_dfm_reset gør ikke - materialisér staging_infra_dfm før denne migration. Uden nulstillingen bliver rækkerne for kontakter uden afdelingsophold stående i fhir.Encounter_Location.',
        1;
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NULL
    PRINT 'Ingen meta.DFMState på denne database - intet checkpoint at nulstille.';
ELSE
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [schema_name] = ''fhir''
                     AND [table_name] = ''Encounter_Location'')
        BEGIN
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''Encounter_Location'',
                 @new_value = NULL,
                 @reason = N''encounter_location_view bruger forEach: full load markerer rækkerne for kontakter uden afdelingsophold slettet.'',
                 @scope = ''staging'';
            PRINT ''Checkpointet fhir / Encounter_Location er sat til NULL; næste kørsel er en full load.'';
        END
        ELSE
            PRINT ''Intet checkpoint for fhir / Encounter_Location på denne database - intet at nulstille.'';';
GO
