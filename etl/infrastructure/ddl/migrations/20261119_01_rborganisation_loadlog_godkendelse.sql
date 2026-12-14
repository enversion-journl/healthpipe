-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Add the approval columns to sec.RBOrganisationLoadLog.
--
-- populate_security writes the removed RB grants, the users that lose all RB
-- grants and the Dagster run id per load. When an operator approves a blocked
-- load through run config, the swapped load stores the approved LoadLogId.
--
-- The table exists on staging and DSO. On staging, populate_security and the CLI in
-- load_healthpipe_ad_to_mssql.py write to it; CLI rows have DagsterRunId NULL. All columns are
-- NULL-able, so existing rows keep their values. Every statement is
-- guarded on the table and the column, so a re-run is a no-op. The base DDL
-- (tables/security/01_tables.sql) has the end state.
-- ============================================================================

SET QUOTED_IDENTIFIER ON;
GO

IF OBJECT_ID(N'[sec].[RBOrganisationLoadLog]', 'U') IS NOT NULL
   AND COL_LENGTH(N'sec.RBOrganisationLoadLog', N'TildelingerFjernet') IS NULL
    ALTER TABLE [sec].[RBOrganisationLoadLog] ADD [TildelingerFjernet] INT NULL;
GO

IF OBJECT_ID(N'[sec].[RBOrganisationLoadLog]', 'U') IS NOT NULL
   AND COL_LENGTH(N'sec.RBOrganisationLoadLog', N'BrugereMistet') IS NULL
    ALTER TABLE [sec].[RBOrganisationLoadLog] ADD [BrugereMistet] INT NULL;
GO

IF OBJECT_ID(N'[sec].[RBOrganisationLoadLog]', 'U') IS NOT NULL
   AND COL_LENGTH(N'sec.RBOrganisationLoadLog', N'DagsterRunId') IS NULL
    ALTER TABLE [sec].[RBOrganisationLoadLog] ADD [DagsterRunId] NVARCHAR(64) NULL;
GO

IF OBJECT_ID(N'[sec].[RBOrganisationLoadLog]', 'U') IS NOT NULL
   AND COL_LENGTH(N'sec.RBOrganisationLoadLog', N'GodkendtLoadLogId') IS NULL
    ALTER TABLE [sec].[RBOrganisationLoadLog] ADD [GodkendtLoadLogId] INT NULL;
GO
