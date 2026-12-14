-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Move the delivery line's updating user to fct.Vareudlevering as an ILSBruger key,
-- and add the update date.
--
-- The updating user (udlev.bruger) is a role of the delivery line, so it becomes an
-- ILSBruger key on fct.Vareudlevering, together with the update date (udlev.sysdato)
-- as a date key and a timestamp. dim.Vareudlevering loses the raw bruger column.
--
-- fct.Vareudlevering gets the three columns with the default -1 (unknown);
-- fct_Vareudlevering fills them on its next full_load. dim.Vareudlevering.bruger has
-- no default constraint, so a guarded DROP COLUMN is enough.
--
-- vw_fct.Vareudlevering_ReeltForbrug is SELECT v.* over fct.Vareudlevering: a view
-- keeps the column list it had when it was created, so it is refreshed last. The view
-- exists on DSO only, hence the OBJECT_ID guard. Every statement is guarded on the
-- table and the column, so a re-run is a no-op. Runs on staging and DSO; the base DDL
-- (02_dims.sql, 03_facts.sql) has the end state.
-- ============================================================================

SET QUOTED_IDENTIFIER ON;
GO

-- fct.Vareudlevering: the ILSBruger key and the update date pair.
IF OBJECT_ID(N'[fct].[Vareudlevering]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Vareudlevering', N'dw_ek_ILSBruger_ajourfoert_af') IS NULL
    ALTER TABLE [fct].[Vareudlevering] ADD
        [dw_ek_ILSBruger_ajourfoert_af] INT NOT NULL
            CONSTRAINT [DF_Vareudlevering_dw_ek_ILSBruger_ajourfoert_af] DEFAULT -1;
GO

IF OBJECT_ID(N'[fct].[Vareudlevering]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Vareudlevering', N'dw_ek_Dato_ajourfoert') IS NULL
    ALTER TABLE [fct].[Vareudlevering] ADD
        [dw_ek_Dato_ajourfoert] INT NOT NULL
            CONSTRAINT [DF_Vareudlevering_dw_ek_Dato_ajourfoert] DEFAULT -1;
GO

IF OBJECT_ID(N'[fct].[Vareudlevering]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Vareudlevering', N'dato_tid_ajourfoert') IS NULL
    ALTER TABLE [fct].[Vareudlevering] ADD [dato_tid_ajourfoert] DATETIME2 NULL;
GO

-- dim.Vareudlevering: drop the raw updating user.
IF OBJECT_ID(N'[dim].[Vareudlevering]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Vareudlevering', N'bruger') IS NOT NULL
    ALTER TABLE [dim].[Vareudlevering] DROP COLUMN [bruger];
GO

-- vw_fct.Vareudlevering_ReeltForbrug is SELECT v.*: refresh it so its column list
-- matches the new column set of fct.Vareudlevering.
IF OBJECT_ID(N'[vw_fct].[Vareudlevering_ReeltForbrug]', 'V') IS NOT NULL
    EXEC sp_refreshview N'[vw_fct].[Vareudlevering_ReeltForbrug]';
GO
