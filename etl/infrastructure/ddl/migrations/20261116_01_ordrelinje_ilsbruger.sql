-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Add the order line's creator, updating user and update date to fct.Ordrelinje.
--
-- The creator (ordvare.oprini) and the updating user (ordvare.bruger) are roles of
-- the order line, so they become ILSBruger keys on fct.Ordrelinje, together with the
-- update date (ordvare.sysdato) as a date key and a timestamp.
--
-- The four columns get the default -1 (unknown); fct_Ordrelinje fills them on its
-- next full_load. Nothing is dropped. No view reads fct.Ordrelinje, so no
-- sp_refreshview is needed. Every statement is guarded on the table and the column,
-- so a re-run is a no-op. Runs on staging and DSO; the base DDL (03_facts.sql) has the
-- end state.
-- ============================================================================

SET QUOTED_IDENTIFIER ON;
GO

IF OBJECT_ID(N'[fct].[Ordrelinje]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Ordrelinje', N'dw_ek_ILSBruger_oprettet_af') IS NULL
    ALTER TABLE [fct].[Ordrelinje] ADD
        [dw_ek_ILSBruger_oprettet_af] INT NOT NULL
            CONSTRAINT [DF_Ordrelinje_dw_ek_ILSBruger_oprettet_af] DEFAULT -1;
GO

IF OBJECT_ID(N'[fct].[Ordrelinje]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Ordrelinje', N'dw_ek_ILSBruger_ajourfoert_af') IS NULL
    ALTER TABLE [fct].[Ordrelinje] ADD
        [dw_ek_ILSBruger_ajourfoert_af] INT NOT NULL
            CONSTRAINT [DF_Ordrelinje_dw_ek_ILSBruger_ajourfoert_af] DEFAULT -1;
GO

IF OBJECT_ID(N'[fct].[Ordrelinje]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Ordrelinje', N'dw_ek_Dato_ajourfoert') IS NULL
    ALTER TABLE [fct].[Ordrelinje] ADD
        [dw_ek_Dato_ajourfoert] INT NOT NULL
            CONSTRAINT [DF_Ordrelinje_dw_ek_Dato_ajourfoert] DEFAULT -1;
GO

IF OBJECT_ID(N'[fct].[Ordrelinje]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Ordrelinje', N'dato_tid_ajourfoert') IS NULL
    ALTER TABLE [fct].[Ordrelinje] ADD [dato_tid_ajourfoert] DATETIME2 NULL;
GO
