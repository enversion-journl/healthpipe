-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Idempotent: dw_sk_Borger and populationsansvar on fct.DRGKontakt.
--
--   * dw_sk_Borger INT NOT NULL DEFAULT -1 and populationsansvar NVARCHAR(50)
--     NULL, last in the table. The borger_keys_fct_DRGKontakt asset fills them
--     from dim.Borger; its first run has no checkpoint and evaluates every row.
--
--   * Views over the table in this database are refreshed with sp_refreshview,
--     so a view with SELECT * shows the new columns. The views are found
--     through sys.sql_expression_dependencies when the migration runs, so a
--     view that has been dropped is not refreshed and does not fail the
--     migration. Views in other databases must be refreshed there.
--
-- Base DDL: tables/drg/04_facts.sql. Runs on staging and DSO and can be rerun.
-- ============================================================================

SET XACT_ABORT ON;
SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[fct].[DRGKontakt]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.DRGKontakt', N'dw_sk_Borger') IS NULL
    EXEC(N'ALTER TABLE [fct].[DRGKontakt] ADD [dw_sk_Borger] INT NOT NULL
        CONSTRAINT [DF_DRGKontakt_dw_sk_Borger] DEFAULT -1;');
GO

IF OBJECT_ID(N'[fct].[DRGKontakt]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.DRGKontakt', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [fct].[DRGKontakt] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO

DECLARE @view NVARCHAR(517);
DECLARE views CURSOR LOCAL FAST_FORWARD FOR
    SELECT DISTINCT QUOTENAME(OBJECT_SCHEMA_NAME(d.referencing_id)) + N'.'
                  + QUOTENAME(OBJECT_NAME(d.referencing_id))
    FROM sys.sql_expression_dependencies AS d
    INNER JOIN sys.views AS v ON v.object_id = d.referencing_id
    WHERE d.referenced_id = OBJECT_ID(N'[fct].[DRGKontakt]')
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
