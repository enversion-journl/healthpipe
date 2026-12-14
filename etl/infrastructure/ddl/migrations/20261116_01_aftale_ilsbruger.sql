-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Replace dim.Aftale's raw user column with an ILSBruger key.
--
-- The user who last updated the agreement (lafth.bruger) is a role of the
-- agreement, so it becomes an ILSBruger key on dim.Aftale. dim.Aftale loses
-- bruger (the raw initials).
--
-- dw_ek_ILSBruger_ajourfoert_af gets the default -1 (unknown); dim_Aftale fills it
-- on its next run, which restages the whole dimension. bruger was added as a plain
-- NULL column (20260930_02_dim_aftale_lafth_kolonner.sql) with no default
-- constraint, and no index covers it (IX_Dim_Aftale_Nummer includes aftaletype,
-- hoved_start and hoved_slut), so a guarded DROP COLUMN is enough. No view reads
-- dim.Aftale, so no sp_refreshview is needed. Every statement is guarded on the
-- table and the column, so a re-run is a no-op. Runs on staging and DSO; the base
-- DDL (02_dims.sql) has the end state.
-- ============================================================================

SET QUOTED_IDENTIFIER ON;
GO

-- dim.Aftale: the ILSBruger key.
IF OBJECT_ID(N'[dim].[Aftale]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Aftale', N'dw_ek_ILSBruger_ajourfoert_af') IS NULL
    ALTER TABLE [dim].[Aftale] ADD
        [dw_ek_ILSBruger_ajourfoert_af] INT NOT NULL
            CONSTRAINT [DF_Aftale_dw_ek_ILSBruger_ajourfoert_af] DEFAULT -1;
GO

-- dim.Aftale: drop the raw user column.
IF OBJECT_ID(N'[dim].[Aftale]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Aftale', N'bruger') IS NOT NULL
    ALTER TABLE [dim].[Aftale] DROP COLUMN [bruger];
GO
