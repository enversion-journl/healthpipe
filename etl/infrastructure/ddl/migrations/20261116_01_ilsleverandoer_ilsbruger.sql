-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Replace dim.ILSLeverandoer's raw user columns with ILSBruger keys.
--
-- The supplier's creator (lev.oprbruger) and last-updating user (lev.bruger) are
-- roles of the supplier, so they become ILSBruger keys on dim.ILSLeverandoer.
-- dim.ILSLeverandoer loses opr_bruger and ajourfoert_bruger (the raw initials).
--
-- dw_ek_ILSBruger_oprettet_af and dw_ek_ILSBruger_ajourfoert_af get the default -1
-- (unknown); dim_ILSLeverandoer fills them on its next run, which restages the
-- whole dimension. opr_bruger and ajourfoert_bruger are plain NULL columns with no
-- default constraint (02_dims.sql), and no index covers them, so a guarded DROP
-- COLUMN is enough. No view reads dim.ILSLeverandoer, so no sp_refreshview is
-- needed. Every statement is guarded on the table and the column, so a re-run is a
-- no-op. Runs on staging and DSO; the base DDL (02_dims.sql) has the end state.
-- ============================================================================

SET QUOTED_IDENTIFIER ON;
GO

-- dim.ILSLeverandoer: the two ILSBruger keys.
IF OBJECT_ID(N'[dim].[ILSLeverandoer]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.ILSLeverandoer', N'dw_ek_ILSBruger_oprettet_af') IS NULL
    ALTER TABLE [dim].[ILSLeverandoer] ADD
        [dw_ek_ILSBruger_oprettet_af] INT NOT NULL
            CONSTRAINT [DF_ILSLeverandoer_dw_ek_ILSBruger_oprettet_af] DEFAULT -1;
GO

IF OBJECT_ID(N'[dim].[ILSLeverandoer]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.ILSLeverandoer', N'dw_ek_ILSBruger_ajourfoert_af') IS NULL
    ALTER TABLE [dim].[ILSLeverandoer] ADD
        [dw_ek_ILSBruger_ajourfoert_af] INT NOT NULL
            CONSTRAINT [DF_ILSLeverandoer_dw_ek_ILSBruger_ajourfoert_af] DEFAULT -1;
GO

-- dim.ILSLeverandoer: drop the raw user columns.
IF OBJECT_ID(N'[dim].[ILSLeverandoer]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.ILSLeverandoer', N'opr_bruger') IS NOT NULL
    ALTER TABLE [dim].[ILSLeverandoer] DROP COLUMN [opr_bruger];
GO

IF OBJECT_ID(N'[dim].[ILSLeverandoer]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.ILSLeverandoer', N'ajourfoert_bruger') IS NOT NULL
    ALTER TABLE [dim].[ILSLeverandoer] DROP COLUMN [ajourfoert_bruger];
GO
