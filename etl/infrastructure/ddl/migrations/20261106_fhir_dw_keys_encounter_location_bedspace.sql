-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- dw-key columns on fhir.Encounter_Location, fhir.Encounter_BedSpace and
-- fhir.Bed. Additive only.
--
--   * Encounter_Location, Encounter_BedSpace: dw_ek_Borger and dw_sk_Borger,
--     looked up from the encounter's patient_id and the stay's
--     location_period_start (the encounter's period_start for a row without a
--     location); dw_ek_Organisation inherited through location_id from
--     fhir.Location and fhir.Bed respectively.
--   * Bed: dw_ek_Organisation inherited from fhir.Location through
--     part_of_location_id.
--     All INT NOT NULL DEFAULT -1, set by the fhir_dw_keys_* assets; the SoF
--     MERGE lists only the view's columns and leaves them alone.
--   * The vw_fhir views (SELECT *) are refreshed.
--
-- Base DDL: tables/fhir/01_tables.sql. Runs on staging and DSO and can be rerun.
-- ============================================================================

SET XACT_ABORT ON;
GO

-- 1. fhir.Encounter_Location.
IF OBJECT_ID(N'[fhir].[Encounter_Location]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Encounter_Location', N'dw_ek_Borger') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Encounter_Location] ADD [dw_ek_Borger] INT NOT NULL
        CONSTRAINT [DF_Encounter_Location_dw_ek_Borger] DEFAULT -1;');
GO

IF OBJECT_ID(N'[fhir].[Encounter_Location]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Encounter_Location', N'dw_sk_Borger') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Encounter_Location] ADD [dw_sk_Borger] INT NOT NULL
        CONSTRAINT [DF_Encounter_Location_dw_sk_Borger] DEFAULT -1;');
GO

IF OBJECT_ID(N'[fhir].[Encounter_Location]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Encounter_Location', N'dw_ek_Organisation') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Encounter_Location] ADD [dw_ek_Organisation] INT NOT NULL
        CONSTRAINT [DF_Encounter_Location_dw_ek_Organisation] DEFAULT -1;');
GO

-- 2. fhir.Encounter_BedSpace.
IF OBJECT_ID(N'[fhir].[Encounter_BedSpace]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Encounter_BedSpace', N'dw_ek_Borger') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Encounter_BedSpace] ADD [dw_ek_Borger] INT NOT NULL
        CONSTRAINT [DF_Encounter_BedSpace_dw_ek_Borger] DEFAULT -1;');
GO

IF OBJECT_ID(N'[fhir].[Encounter_BedSpace]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Encounter_BedSpace', N'dw_sk_Borger') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Encounter_BedSpace] ADD [dw_sk_Borger] INT NOT NULL
        CONSTRAINT [DF_Encounter_BedSpace_dw_sk_Borger] DEFAULT -1;');
GO

IF OBJECT_ID(N'[fhir].[Encounter_BedSpace]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Encounter_BedSpace', N'dw_ek_Organisation') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Encounter_BedSpace] ADD [dw_ek_Organisation] INT NOT NULL
        CONSTRAINT [DF_Encounter_BedSpace_dw_ek_Organisation] DEFAULT -1;');
GO

-- 3. fhir.Bed.
IF OBJECT_ID(N'[fhir].[Bed]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fhir.Bed', N'dw_ek_Organisation') IS NULL
    EXEC(N'ALTER TABLE [fhir].[Bed] ADD [dw_ek_Organisation] INT NOT NULL
        CONSTRAINT [DF_Bed_dw_ek_Organisation] DEFAULT -1;');
GO

-- 4. SELECT * views keep the column list from their creation.
IF OBJECT_ID(N'[vw_fhir].[Encounter_Location]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[Encounter_Location]';
GO
IF OBJECT_ID(N'[vw_fhir].[Encounter_BedSpace]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[Encounter_BedSpace]';
GO
IF OBJECT_ID(N'[vw_fhir].[Bed]', 'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[Bed]';
GO
