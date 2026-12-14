-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Rehabilitation-plan fields on fhir.ServiceRequest: the sending department's
-- code and name, the plan version and the notification identifier
-- (REHABILITATION_PLAN.SENDER_AFDELING_KODE, SENDER_AFDELING_KODETEKST,
-- PLAN_VERSION, NOTIFICATION_IDENTIFIER).
--
-- The values are built into the resource (rehabilitation_plan_source_meta
-- extension and a notification identifier) but were never projected into the
-- flat table. Only rehabilitation plans carry them; the columns are NULL for
-- HENVISNING and RIS_YDELSE rows.
--
-- SQL-on-FHIR reads by the resource's ts, so a plan nobody touches would keep
-- NULL in the new columns.
-- The fhir_server / RehabilitationPlan checkpoint is therefore reset to
-- 1900-01-01: the next ifdb_dfm_daily_job run reposts every plan, which moves
-- ts, and the ordinary SQL-on-FHIR and DSO sync steps carry the values through.
-- HENVISNING and RIS_YDELSE rows are not reposted.
--
-- Runs against both databases. The DFM state lives in staging, so the reset is
-- fenced on the checkpoint existing: a no-op on DSO and on a database where the
-- builder has not run, whose first run is a full load. The file fails before
-- any change if meta.DFMState exists without meta.usp_dfm_reset.

SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[meta].[usp_dfm_reset]', 'P') IS NULL
    THROW 50013,
        N'meta.DFMState exists but meta.usp_dfm_reset does not - materialise staging_infra_dfm before this migration. Without the reset, existing rehabilitation plans keep NULL in the new columns.',
        1;
GO

IF OBJECT_ID(N'[fhir].[ServiceRequest]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.ServiceRequest', 'sender_afdeling_kode') IS NULL
    ALTER TABLE [fhir].[ServiceRequest] ADD [sender_afdeling_kode] NVARCHAR(512) NULL;
GO

IF OBJECT_ID(N'[fhir].[ServiceRequest]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.ServiceRequest', 'sender_afdeling_kodetekst') IS NULL
    ALTER TABLE [fhir].[ServiceRequest] ADD [sender_afdeling_kodetekst] NVARCHAR(100) NULL;
GO

IF OBJECT_ID(N'[fhir].[ServiceRequest]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.ServiceRequest', 'plan_version') IS NULL
    ALTER TABLE [fhir].[ServiceRequest] ADD [plan_version] NVARCHAR(50) NULL;
GO

IF OBJECT_ID(N'[fhir].[ServiceRequest]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.ServiceRequest', 'notification_identifier') IS NULL
    ALTER TABLE [fhir].[ServiceRequest] ADD [notification_identifier] NVARCHAR(50) NULL;
GO

-- The SELECT * view keeps stored column metadata and must follow the table at once.
IF OBJECT_ID(N'[vw_fhir].[ServiceRequest]', N'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[ServiceRequest]';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NULL
    PRINT 'No meta.DFMState on this database (expected on DSO) - no checkpoint to reset.';
ELSE
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_resource''
                     AND [schema_name] = ''fhir_server'' AND [table_name] = ''RehabilitationPlan'')
        BEGIN
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir_server'', @table_name = ''RehabilitationPlan'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''New rehabilitation-plan columns on fhir.ServiceRequest: every plan is reposted by the ordinary delta.'',
                 @scope = ''staging'';
            PRINT ''RehabilitationPlan checkpoint reset to 1900-01-01; the next ordinary run reposts every plan.'';
        END
        ELSE
            PRINT ''RehabilitationPlan has not run on this database - its first run is a full load.'';';
GO
