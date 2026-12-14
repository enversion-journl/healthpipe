-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Migration: fct.Postering primary key from ref_ledgertrans_id to dw_ek_Postering
--
-- fct.Postering was the only ERP fact keyed on a raw source id. It now follows
-- fct.Finanskladdelinje: the clustered PK is dw_ek_Postering, shared with
-- dim.Postering, and the SydAX id is kept as the business key
-- bk_ref_ledgertrans_id. dw_ek_Postering loses its DEFAULT -1, because a
-- primary key has no unknown member.
--
-- 1) Precondition: stop before anything changes if a row has
--    dw_ek_Postering = -1 or shares its dw_ek_Postering with another row.
-- 2) Drop IX_Fct_Postering_Kreditor, the PK and the default on
--    dw_ek_Postering, then rename ref_ledgertrans_id.
-- 3) Add the PK on dw_ek_Postering and rebuild IX_Fct_Postering_Kreditor.
--
-- Cost: the clustered index is rebuilt over the whole table (64M rows on dev)
-- under a schema-modification lock.
--
-- Every step is guarded on the table's current state, so a partial run and a
-- re-run both complete. Runs on staging and DSO.
SET QUOTED_IDENTIFIER ON;
GO

-- 1) Precondition
IF OBJECT_ID(N'[fct].[Postering]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Postering', N'ref_ledgertrans_id') IS NOT NULL
BEGIN
    IF EXISTS (SELECT 1 FROM [fct].[Postering] WHERE [dw_ek_Postering] = -1)
        THROW 50000, N'fct.Postering has rows with dw_ek_Postering = -1; dw_ek_Postering cannot become the primary key.', 1;
    IF EXISTS (SELECT [dw_ek_Postering] FROM [fct].[Postering] GROUP BY [dw_ek_Postering] HAVING COUNT(*) > 1)
        THROW 50000, N'fct.Postering has duplicate dw_ek_Postering values; dw_ek_Postering cannot become the primary key.', 1;
END
GO

-- 2) Old key
IF OBJECT_ID(N'[fct].[Postering]', 'U') IS NOT NULL
   AND COL_LENGTH(N'fct.Postering', N'ref_ledgertrans_id') IS NOT NULL
   AND COL_LENGTH(N'fct.Postering', N'bk_ref_ledgertrans_id') IS NULL
BEGIN
    DROP INDEX IF EXISTS [IX_Fct_Postering_Kreditor] ON [fct].[Postering];

    IF EXISTS (SELECT 1 FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(N'[fct].[Postering]') AND name = 'PK_Fct_Postering')
        ALTER TABLE [fct].[Postering] DROP CONSTRAINT [PK_Fct_Postering];

    DECLARE @df SYSNAME;
    SELECT @df = dc.name
    FROM sys.default_constraints dc
    JOIN sys.columns c ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id
    WHERE dc.parent_object_id = OBJECT_ID(N'[fct].[Postering]') AND c.name = 'dw_ek_Postering';
    IF @df IS NOT NULL
        EXEC(N'ALTER TABLE [fct].[Postering] DROP CONSTRAINT [' + @df + N']');

    EXEC sp_rename 'fct.Postering.ref_ledgertrans_id', 'bk_ref_ledgertrans_id', 'COLUMN';
END
GO

-- 3) New key
IF OBJECT_ID(N'[fct].[Postering]', 'U') IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(N'[fct].[Postering]') AND type = 'PK')
    ALTER TABLE [fct].[Postering] ADD CONSTRAINT [PK_Fct_Postering] PRIMARY KEY CLUSTERED ([dw_ek_Postering] ASC);
GO

IF OBJECT_ID(N'[fct].[Postering]', 'U') IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[fct].[Postering]') AND name = 'IX_Fct_Postering_Kreditor')
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Fct_Postering_Kreditor] ON [fct].[Postering] (
        [dw_ek_Kreditor] ASC,
        [dw_ek_Kontoplan] ASC
    ) INCLUDE (
        [faktura_nr]
    ) ON [PRIMARY];
END
GO
