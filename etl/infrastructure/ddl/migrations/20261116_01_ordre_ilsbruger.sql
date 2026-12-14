-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Move the order's creator, updating user and update date from dim.Ordre to
-- fct.Ordre.
--
-- The creator (bd_oprid) and the updating user (bruger) are roles of the order
-- event, so they become ILSBruger keys on fct.Ordre, together with the update date
-- (sysdato) as a date key and a timestamp. dim.Ordre loses the six columns that
-- held them: the raw creator, its key, the match source, the update date pair and
-- the raw updating user.
--
-- fct.Ordre gets the four columns with the default -1 (unknown); fct_Ordre fills
-- them on its next full_load. dim.Ordre's two default constraints are dropped
-- before their columns, found through sys.default_constraints so a constraint with
-- an auto-generated name goes too. fct.Ordre's constraint names do not clash with
-- the dim.Ordre ones: default constraint names are scoped to their schema.
--
-- No view reads dim.Ordre or fct.Ordre, so no sp_refreshview is needed. Every
-- statement is guarded on the table and the column, so a re-run is a no-op. Runs
-- on staging and DSO; the base DDL (02_dims.sql, 03_facts.sql) has the end state.
-- ============================================================================

SET QUOTED_IDENTIFIER ON;
GO

-- fct.Ordre: the two ILSBruger keys and the update date pair.
IF OBJECT_ID(N'[fct].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Ordre', N'dw_ek_ILSBruger_oprettet_af') IS NULL
    ALTER TABLE [fct].[Ordre] ADD
        [dw_ek_ILSBruger_oprettet_af] INT NOT NULL
            CONSTRAINT [DF_Ordre_dw_ek_ILSBruger_oprettet_af] DEFAULT -1;
GO

IF OBJECT_ID(N'[fct].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Ordre', N'dw_ek_ILSBruger_ajourfoert_af') IS NULL
    ALTER TABLE [fct].[Ordre] ADD
        [dw_ek_ILSBruger_ajourfoert_af] INT NOT NULL
            CONSTRAINT [DF_Ordre_dw_ek_ILSBruger_ajourfoert_af] DEFAULT -1;
GO

IF OBJECT_ID(N'[fct].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Ordre', N'dw_ek_Dato_ajourfoert') IS NULL
    ALTER TABLE [fct].[Ordre] ADD
        [dw_ek_Dato_ajourfoert] INT NOT NULL
            CONSTRAINT [DF_Ordre_dw_ek_Dato_ajourfoert] DEFAULT -1;
GO

IF OBJECT_ID(N'[fct].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Ordre', N'dato_tid_ajourfoert') IS NULL
    ALTER TABLE [fct].[Ordre] ADD [dato_tid_ajourfoert] DATETIME2 NULL;
GO

-- dim.Ordre: drop the default constraints of the two NOT NULL columns first.
-- Once the columns are gone no constraint matches, so a re-run drops nothing.
IF OBJECT_ID(N'[dim].[Ordre]', 'U') IS NOT NULL
BEGIN
    DECLARE @sql NVARCHAR(MAX);

    SELECT @sql = STRING_AGG(
        CAST(N'ALTER TABLE [dim].[Ordre] DROP CONSTRAINT ' + QUOTENAME(dc.name) + N';'
             AS NVARCHAR(MAX)),
        NCHAR(10))
    FROM sys.default_constraints AS dc
    INNER JOIN sys.columns AS c
        ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id
    WHERE dc.parent_object_id = OBJECT_ID(N'[dim].[Ordre]')
      AND c.name IN (N'dw_ek_ILSBruger_oprettet_af', N'dw_ek_Dato_ajourfoert');

    IF @sql IS NOT NULL
        EXEC sp_executesql @sql;
END
GO

-- dim.Ordre: drop the six columns.
IF OBJECT_ID(N'[dim].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Ordre', N'ordre_oprettet_af') IS NOT NULL
    ALTER TABLE [dim].[Ordre] DROP COLUMN [ordre_oprettet_af];
GO

IF OBJECT_ID(N'[dim].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Ordre', N'dw_ek_ILSBruger_oprettet_af') IS NOT NULL
    ALTER TABLE [dim].[Ordre] DROP COLUMN [dw_ek_ILSBruger_oprettet_af];
GO

IF OBJECT_ID(N'[dim].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Ordre', N'ilsbruger_match_kilde') IS NOT NULL
    ALTER TABLE [dim].[Ordre] DROP COLUMN [ilsbruger_match_kilde];
GO

IF OBJECT_ID(N'[dim].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Ordre', N'dw_ek_Dato_ajourfoert') IS NOT NULL
    ALTER TABLE [dim].[Ordre] DROP COLUMN [dw_ek_Dato_ajourfoert];
GO

IF OBJECT_ID(N'[dim].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Ordre', N'dato_tid_ajourfoert') IS NOT NULL
    ALTER TABLE [dim].[Ordre] DROP COLUMN [dato_tid_ajourfoert];
GO

IF OBJECT_ID(N'[dim].[Ordre]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Ordre', N'ajourfoert_bruger') IS NOT NULL
    ALTER TABLE [dim].[Ordre] DROP COLUMN [ajourfoert_bruger];
GO
