-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261208_02_dim_kontoplan_kolonner
--
-- dim.Kontoplan is rebuilt on SydAX' own structures:
--
--   * New columns, NULL, last in the table: the account's kontostreng
--     (virksomhedsenhed, afdeling, omkostningssted with texts and dates), its
--     hovedkonto, er_lukket, gruppering and art dates, e1, the path s8-s20 with
--     texts, and afdeling_afviger_fra_sti.
--   * dw_ek_Okosted INT NOT NULL DEFAULT -1: the account's omkostningssted in
--     dim.Okosted. Existing rows, the -1 row included, get -1.
--   * s1-s7 widen to NVARCHAR(100) and tekst_s1-tekst_s7 to NVARCHAR(1000), the
--     width of the hierarchy's nummer and tekst columns.
--
-- dim_Kontoplan fills the columns on its next run: it rebuilds every account
-- from the archives and updates each row whose values changed. The DSO copy
-- follows through 20261208_02_reset_dim_kontoplan_dso_checkpoint.
--
-- Views over the table in this database are refreshed with sp_refreshview, so
-- a view with SELECT * shows the new columns. The views are found through
-- sys.sql_expression_dependencies when the migration runs.
--
-- Base DDL: tables/erp/02_dims.sql. Runs on staging and DSO and can be rerun.
-- ============================================================================

SET XACT_ABORT ON;
SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'er_lukket') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [er_lukket] BIT NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'hovedkontonummer') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [hovedkontonummer] NVARCHAR(20) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_hovedkonto') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_hovedkonto] NVARCHAR(60) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'aktiv_fra_gruppering') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [aktiv_fra_gruppering] DATE NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'aktiv_til_gruppering') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [aktiv_til_gruppering] DATE NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'suspenderet_gruppering') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [suspenderet_gruppering] INT NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'aktiv_fra_art') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [aktiv_fra_art] DATE NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'aktiv_til_art') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [aktiv_til_art] DATE NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'virksomhedsenhed') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [virksomhedsenhed] NVARCHAR(20) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_virksomhedsenhed') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_virksomhedsenhed] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'afdelingsnummer') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [afdelingsnummer] NVARCHAR(20) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_afdeling') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_afdeling] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'aktiv_fra_afdeling') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [aktiv_fra_afdeling] DATE NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'aktiv_til_afdeling') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [aktiv_til_afdeling] DATE NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_omkostningssted') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_omkostningssted] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'aktiv_fra_omkostningssted') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [aktiv_fra_omkostningssted] DATE NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'aktiv_til_omkostningssted') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [aktiv_til_omkostningssted] DATE NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'e1') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [e1] NVARCHAR(4) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_e1') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_e1] NVARCHAR(360) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's8') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s8] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's9') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s9] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's10') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s10] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's11') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s11] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's12') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s12] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's13') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s13] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's14') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s14] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's15') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s15] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's16') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s16] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's17') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s17] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's18') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s18] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's19') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s19] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's20') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [s20] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s8') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s8] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s9') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s9] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s10') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s10] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s11') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s11] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s12') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s12] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s13') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s13] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s14') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s14] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s15') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s15] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s16') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s16] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s17') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s17] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s18') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s18] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s19') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s19] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s20') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [tekst_s20] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'afdeling_afviger_fra_sti') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [afdeling_afviger_fra_sti] BIT NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'dw_ek_Okosted') IS NULL
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ADD [dw_ek_Okosted] INT NOT NULL
        CONSTRAINT [DF_Kontoplan_dw_ek_Okosted] DEFAULT -1;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's1') < 200
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [s1] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's2') < 200
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [s2] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's3') < 200
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [s3] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's4') < 200
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [s4] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's5') < 200
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [s5] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's6') < 200
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [s6] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N's7') < 200
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [s7] NVARCHAR(100) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s1') < 2000
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [tekst_s1] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s2') < 2000
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [tekst_s2] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s3') < 2000
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [tekst_s3] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s4') < 2000
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [tekst_s4] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s5') < 2000
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [tekst_s5] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s6') < 2000
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [tekst_s6] NVARCHAR(1000) NULL;');
GO

IF OBJECT_ID(N'[dim].[Kontoplan]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Kontoplan', N'tekst_s7') < 2000
    EXEC(N'ALTER TABLE [dim].[Kontoplan] ALTER COLUMN [tekst_s7] NVARCHAR(1000) NULL;');
GO

DECLARE @view NVARCHAR(517);
DECLARE views CURSOR LOCAL FAST_FORWARD FOR
    SELECT DISTINCT QUOTENAME(OBJECT_SCHEMA_NAME(d.referencing_id)) + N'.'
                  + QUOTENAME(OBJECT_NAME(d.referencing_id))
    FROM sys.sql_expression_dependencies AS d
    INNER JOIN sys.views AS v ON v.object_id = d.referencing_id
    WHERE d.referenced_id = OBJECT_ID(N'[dim].[Kontoplan]')
      AND OBJECTPROPERTY(d.referencing_id, 'IsSchemaBound') = 0;
OPEN views;
FETCH NEXT FROM views INTO @view;
WHILE @@FETCH_STATUS = 0
BEGIN
    IF OBJECT_ID(@view, 'V') IS NOT NULL
    BEGIN
        PRINT N'Refreshing ' + @view;
        EXEC sys.sp_refreshview @view;
    END
    FETCH NEXT FROM views INTO @view;
END
CLOSE views;
DEALLOCATE views;
GO
