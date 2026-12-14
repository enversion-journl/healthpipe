-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Replace dim.ILSVare's raw creator columns with an ILSBruger key.
--
-- The item's creator (vare.oprbruger) is a role of the item, so it becomes an
-- ILSBruger key on dim.ILSVare. dim.ILSVare loses opr_bruger (the raw initials)
-- and opr_bruger_navn (the user's name, which lives on dim.ILSBruger).
--
-- dw_ek_ILSBruger_oprettet_af gets the default -1 (unknown); dim_ILSVare fills it
-- on its next full_load. opr_bruger and opr_bruger_navn were added as plain NULL
-- columns (20260625_01_add_ilsvare_columns.sql) with no default constraint and
-- no index, so a guarded DROP COLUMN is enough. No view reads dim.ILSVare, so no
-- sp_refreshview is needed. Every statement is guarded on the table and the column,
-- so a re-run is a no-op. Runs on staging and DSO; the base DDL (02_dims.sql) has
-- the end state.
-- ============================================================================

SET QUOTED_IDENTIFIER ON;
GO

-- dim.ILSVare: the ILSBruger key.
IF OBJECT_ID(N'[dim].[ILSVare]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.ILSVare', N'dw_ek_ILSBruger_oprettet_af') IS NULL
    ALTER TABLE [dim].[ILSVare] ADD
        [dw_ek_ILSBruger_oprettet_af] INT NOT NULL
            CONSTRAINT [DF_ILSVare_dw_ek_ILSBruger_oprettet_af] DEFAULT -1;
GO

-- dim.ILSVare: drop the raw creator columns.
IF OBJECT_ID(N'[dim].[ILSVare]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.ILSVare', N'opr_bruger') IS NOT NULL
    ALTER TABLE [dim].[ILSVare] DROP COLUMN [opr_bruger];
GO

IF OBJECT_ID(N'[dim].[ILSVare]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.ILSVare', N'opr_bruger_navn') IS NOT NULL
    ALTER TABLE [dim].[ILSVare] DROP COLUMN [opr_bruger_navn];
GO
