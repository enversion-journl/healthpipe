-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- populationsansvar on the flat fhir tables with borger keys.
--
--   * populationsansvar NVARCHAR(50) NULL on fhir.EpisodeOfCare, Appointment,
--     CarePlan, CarePlan_Activity, DocumentReference, Encounter, ServiceRequest,
--     Encounter_Location and Encounter_BedSpace. Set by the fhir_dw_keys_*
--     assets from the dim.Borger version dw_sk_Borger points at; NULL when
--     dw_sk_Borger is -1.
--   * IX_Dim_Borger_FhirPatientId_Temporal gets populationsansvar in its
--     INCLUDE, so the lookup reads it from the index.
--   * The vw_fhir views (SELECT *) are refreshed.
--   * Each table's dw-key checkpoint (fhir / <table>_DWKeys) is reset to
--     1900-01-01, so the next ordinary run re-evaluates every row and fills the
--     column. The reset is fenced on the checkpoint existing: it is a no-op on
--     DSO and where the dw-key asset has not run, whose first run is a full
--     pass. A rerun resets the checkpoints again.
--
-- Base DDL: tables/fhir/01_tables.sql and tables/shared_dimensions/02_dims.sql.
-- Runs on staging and DSO and can be rerun.
-- ============================================================================

SET XACT_ABORT ON;
SET NOCOUNT ON;
GO

-- 1. populationsansvar columns.
IF OBJECT_ID(N'[fhir].[EpisodeOfCare]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.EpisodeOfCare', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fhir].[EpisodeOfCare] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

IF OBJECT_ID(N'[fhir].[Appointment]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Appointment', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Appointment] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

IF OBJECT_ID(N'[fhir].[CarePlan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.CarePlan', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fhir].[CarePlan] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

IF OBJECT_ID(N'[fhir].[CarePlan_Activity]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.CarePlan_Activity', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fhir].[CarePlan_Activity] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

IF OBJECT_ID(N'[fhir].[DocumentReference]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.DocumentReference', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fhir].[DocumentReference] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

IF OBJECT_ID(N'[fhir].[Encounter]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Encounter', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Encounter] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

IF OBJECT_ID(N'[fhir].[ServiceRequest]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.ServiceRequest', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fhir].[ServiceRequest] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

IF OBJECT_ID(N'[fhir].[Encounter_Location]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Encounter_Location', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Encounter_Location] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

IF OBJECT_ID(N'[fhir].[Encounter_BedSpace]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Encounter_BedSpace', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Encounter_BedSpace] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

-- 2. populationsansvar in the dim.Borger lookup index.
IF OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Borger', N'populationsansvar') IS NOT NULL
   AND EXISTS (
       SELECT 1 FROM sys.indexes
       WHERE object_id = OBJECT_ID(N'[dim].[Borger]') AND name = N'IX_Dim_Borger_FhirPatientId_Temporal'
   )
   AND NOT EXISTS (
       SELECT 1
       FROM sys.indexes AS i
       JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
       JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
       WHERE i.object_id = OBJECT_ID(N'[dim].[Borger]')
         AND i.name = N'IX_Dim_Borger_FhirPatientId_Temporal'
         AND c.name = N'populationsansvar'
   )
    EXEC(N'CREATE NONCLUSTERED INDEX [IX_Dim_Borger_FhirPatientId_Temporal]
        ON [dim].[Borger] ([fhir_Patient_id] ASC, [dw_valid_from] ASC, [dw_valid_to] ASC)
        INCLUDE ([dw_ek_Borger], [dw_sk_Borger], [dw_is_deleted], [populationsansvar])
        WITH (DROP_EXISTING = ON) ON [PRIMARY];');
GO

-- 3. SELECT * views keep the column list from their creation.
IF OBJECT_ID(N'[vw_fhir].[EpisodeOfCare]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[EpisodeOfCare]';
GO
IF OBJECT_ID(N'[vw_fhir].[Appointment]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[Appointment]';
GO
IF OBJECT_ID(N'[vw_fhir].[CarePlan]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[CarePlan]';
GO
IF OBJECT_ID(N'[vw_fhir].[CarePlan_Activity]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[CarePlan_Activity]';
GO
IF OBJECT_ID(N'[vw_fhir].[DocumentReference]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[DocumentReference]';
GO
IF OBJECT_ID(N'[vw_fhir].[Encounter]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[Encounter]';
GO
IF OBJECT_ID(N'[vw_fhir].[ServiceRequest]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[ServiceRequest]';
GO
IF OBJECT_ID(N'[vw_fhir].[Encounter_Location]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[Encounter_Location]';
GO
IF OBJECT_ID(N'[vw_fhir].[Encounter_BedSpace]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[Encounter_BedSpace]';
GO

-- 4. Re-evaluate every row once. The DFM state lives in staging.
IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[meta].[usp_dfm_reset]', 'P') IS NULL
    THROW 50015,
        N'meta.DFMState exists but meta.usp_dfm_reset does not - materialise staging_infra_dfm before this migration. Without the reset, rows that do not change keep populationsansvar NULL.',
        1;
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_table''
                     AND [schema_name] = ''fhir'' AND [table_name] = ''EpisodeOfCare_DWKeys'')
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''EpisodeOfCare_DWKeys'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''populationsansvar on fhir.EpisodeOfCare: every row is re-evaluated once by the ordinary run.'',
                 @scope = ''staging'';';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_table''
                     AND [schema_name] = ''fhir'' AND [table_name] = ''Appointment_DWKeys'')
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''Appointment_DWKeys'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''populationsansvar on fhir.Appointment: every row is re-evaluated once by the ordinary run.'',
                 @scope = ''staging'';';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_table''
                     AND [schema_name] = ''fhir'' AND [table_name] = ''CarePlan_DWKeys'')
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''CarePlan_DWKeys'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''populationsansvar on fhir.CarePlan: every row is re-evaluated once by the ordinary run.'',
                 @scope = ''staging'';';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_table''
                     AND [schema_name] = ''fhir'' AND [table_name] = ''CarePlan_Activity_DWKeys'')
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''CarePlan_Activity_DWKeys'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''populationsansvar on fhir.CarePlan_Activity: every row is re-evaluated once by the ordinary run.'',
                 @scope = ''staging'';';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_table''
                     AND [schema_name] = ''fhir'' AND [table_name] = ''DocumentReference_DWKeys'')
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''DocumentReference_DWKeys'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''populationsansvar on fhir.DocumentReference: every row is re-evaluated once by the ordinary run.'',
                 @scope = ''staging'';';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_table''
                     AND [schema_name] = ''fhir'' AND [table_name] = ''Encounter_DWKeys'')
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''Encounter_DWKeys'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''populationsansvar on fhir.Encounter: every row is re-evaluated once by the ordinary run.'',
                 @scope = ''staging'';';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_table''
                     AND [schema_name] = ''fhir'' AND [table_name] = ''ServiceRequest_DWKeys'')
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''ServiceRequest_DWKeys'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''populationsansvar on fhir.ServiceRequest: every row is re-evaluated once by the ordinary run.'',
                 @scope = ''staging'';';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_table''
                     AND [schema_name] = ''fhir'' AND [table_name] = ''Encounter_Location_DWKeys'')
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''Encounter_Location_DWKeys'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''populationsansvar on fhir.Encounter_Location: every row is re-evaluated once by the ordinary run.'',
                 @scope = ''staging'';';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_table''
                     AND [schema_name] = ''fhir'' AND [table_name] = ''Encounter_BedSpace_DWKeys'')
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir'', @table_name = ''Encounter_BedSpace_DWKeys'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''populationsansvar on fhir.Encounter_BedSpace: every row is re-evaluated once by the ordinary run.'',
                 @scope = ''staging'';';
GO
