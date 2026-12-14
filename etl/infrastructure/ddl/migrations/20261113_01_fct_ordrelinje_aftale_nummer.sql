-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- aftale_nummer on an existing fct.Ordrelinje.
--
--   * The base DDL (ddl/tables/erp/03_facts.sql) has the column, but a
--     database that created the table before the column came in never gets it
--     from the IF NOT EXISTS block. This adds it on staging and DSO alike:
--     dso_infra_erp loads the same file, and the DSO sync stops on a column
--     difference between the two databases.
--   * In the same transaction the staging checkpoint for fct.Ordrelinje is
--     deleted, so the next erp_daily_dfm_job rebuilds pre_stg_Ordrelinje_ils
--     from the archive and the MERGE fills aftale_nummer on the existing rows.
--     The DSO sync watermark (scope 'dso') stays: the MERGE stamps
--     dw_timestamp_update on every row it changes, so the sync picks them up
--     as a delta.
--   * No view reads fct.Ordrelinje, so no sp_refreshview.
--
-- Where the table does not exist yet, or already has the column, the file is a
-- no-op; a new table gets the column from the base DDL. Can be rerun.
-- ============================================================================

SET XACT_ABORT ON;
SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[fct].[Ordrelinje]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Ordrelinje', N'aftale_nummer') IS NULL
BEGIN
    BEGIN TRANSACTION;

    ALTER TABLE [fct].[Ordrelinje] ADD [aftale_nummer] NVARCHAR(12) NULL;

    IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
        DELETE FROM [meta].[DFMState]
        WHERE [scope] = 'staging'
          AND [target_type] = 'fact'
          AND [schema_name] = 'fct'
          AND [table_name] = 'Ordrelinje';

    COMMIT TRANSACTION;
END
GO
