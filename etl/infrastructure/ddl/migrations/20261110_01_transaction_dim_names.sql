-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Migration: dim.UdredningsretEgenskaber -> dim.Udredningsforloeb
--            dim.DRGKontaktEgenskaber    -> dim.DRGKontakt
--
-- Both dimensions are transaction dimensions: their primary key is the fact's
-- key (dw_ek_Udredningsforloeb, dw_ek_DRGKontakt), minted in the shared map.
-- The naming standard names such a dimension after its fact, so the key
-- dw_ek_<Tabel> matches the table on both sides.
--
-- 1) The dim tables and their staging tables (stg.dim_*) are renamed, with
--    their primary key, index and default-constraint names. sp_rename keeps
--    the rows, so no reload is needed.
-- 2) DFM state and DFM run-log rows for dim/stg, and the legacy sync
--    watermark rows, follow the new names, so the staging checkpoints and the
--    DSO sync watermarks (scope 'dso' in meta.DFMState) carry over and the next
--    run stays a delta.
--
-- Every step is guarded on the old name existing, and the table, constraint,
-- DFM state and watermark renames also on the new name not existing, so a
-- fresh database and a re-run are no-ops. Runs on staging and DSO; the stg
-- tables and DFM state exist only on staging.
--
-- Base DDL: tables/udredningsret/03_dims.sql, tables/udredningsret/05_seeds.sql,
-- tables/drg/03_dims.sql and tables/drg/05_seeds.sql.
SET QUOTED_IDENTIFIER ON;
GO

-- 1) Tables
IF OBJECT_ID(N'[dim].[UdredningsretEgenskaber]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[dim].[Udredningsforloeb]', 'U') IS NULL
    EXEC sp_rename 'dim.UdredningsretEgenskaber', 'Udredningsforloeb';
GO
IF OBJECT_ID(N'[dim].[DRGKontaktEgenskaber]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[dim].[DRGKontakt]', 'U') IS NULL
    EXEC sp_rename 'dim.DRGKontaktEgenskaber', 'DRGKontakt';
GO
IF OBJECT_ID(N'[stg].[dim_UdredningsretEgenskaber]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[stg].[dim_Udredningsforloeb]', 'U') IS NULL
    EXEC sp_rename 'stg.dim_UdredningsretEgenskaber', 'dim_Udredningsforloeb';
GO
IF OBJECT_ID(N'[stg].[dim_DRGKontaktEgenskaber]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[stg].[dim_DRGKontakt]', 'U') IS NULL
    EXEC sp_rename 'stg.dim_DRGKontaktEgenskaber', 'dim_DRGKontakt';
GO

-- Primary key and index names. Renaming the index that backs a primary key
-- renames the constraint as well.
IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[dim].[Udredningsforloeb]') AND name = 'PK_Dim_UdredningsretEgenskaber')
    EXEC sp_rename 'dim.Udredningsforloeb.PK_Dim_UdredningsretEgenskaber', 'PK_Dim_Udredningsforloeb', 'INDEX';
GO
IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[dim].[Udredningsforloeb]') AND name = 'IX_Dim_UdredningsretEgenskaber_clean_code')
    EXEC sp_rename 'dim.Udredningsforloeb.IX_Dim_UdredningsretEgenskaber_clean_code', 'IX_Dim_Udredningsforloeb_clean_code', 'INDEX';
GO
IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[dim].[Udredningsforloeb]') AND name = 'IX_Dim_UdredningsretEgenskaber_Watermark')
    EXEC sp_rename 'dim.Udredningsforloeb.IX_Dim_UdredningsretEgenskaber_Watermark', 'IX_Dim_Udredningsforloeb_Watermark', 'INDEX';
GO
IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[stg].[dim_Udredningsforloeb]') AND name = 'IX_dim_UdredningsretEgenskaber_PK')
    EXEC sp_rename 'stg.dim_Udredningsforloeb.IX_dim_UdredningsretEgenskaber_PK', 'IX_dim_Udredningsforloeb_PK', 'INDEX';
GO
IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[dim].[DRGKontakt]') AND name = 'PK_Dim_DRGKontaktEgenskaber')
    EXEC sp_rename 'dim.DRGKontakt.PK_Dim_DRGKontaktEgenskaber', 'PK_Dim_DRGKontakt', 'INDEX';
GO
IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[dim].[DRGKontakt]') AND name = 'IX_Dim_DRGKontaktEgenskaber_clean_code')
    EXEC sp_rename 'dim.DRGKontakt.IX_Dim_DRGKontaktEgenskaber_clean_code', 'IX_Dim_DRGKontakt_clean_code', 'INDEX';
GO
IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[dim].[DRGKontakt]') AND name = 'IX_Dim_DRGKontaktEgenskaber_Watermark')
    EXEC sp_rename 'dim.DRGKontakt.IX_Dim_DRGKontaktEgenskaber_Watermark', 'IX_Dim_DRGKontakt_Watermark', 'INDEX';
GO
IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[stg].[dim_DRGKontakt]') AND name = 'IX_dim_DRGKontaktEgenskaber_PK')
    EXEC sp_rename 'stg.dim_DRGKontakt.IX_dim_DRGKontaktEgenskaber_PK', 'IX_dim_DRGKontakt_PK', 'INDEX';
GO

-- Default-constraint names. Constraint names are unique per schema; the
-- DF_Udredningsforloeb_* and DF_DRGKontakt_* names on the map and fact tables
-- live in the map and fct schemas.
IF EXISTS (SELECT 1 FROM sys.default_constraints WHERE parent_object_id = OBJECT_ID(N'[dim].[Udredningsforloeb]') AND name = 'DF_UdredningsretEgenskaber_dw_timestamp_insert')
   AND OBJECT_ID(N'[dim].[DF_Udredningsforloeb_dw_timestamp_insert]') IS NULL
    EXEC sp_rename 'dim.DF_UdredningsretEgenskaber_dw_timestamp_insert', 'DF_Udredningsforloeb_dw_timestamp_insert', 'OBJECT';
GO
IF EXISTS (SELECT 1 FROM sys.default_constraints WHERE parent_object_id = OBJECT_ID(N'[dim].[Udredningsforloeb]') AND name = 'DF_UdredningsretEgenskaber_dw_timestamp_update')
   AND OBJECT_ID(N'[dim].[DF_Udredningsforloeb_dw_timestamp_update]') IS NULL
    EXEC sp_rename 'dim.DF_UdredningsretEgenskaber_dw_timestamp_update', 'DF_Udredningsforloeb_dw_timestamp_update', 'OBJECT';
GO
IF EXISTS (SELECT 1 FROM sys.default_constraints WHERE parent_object_id = OBJECT_ID(N'[dim].[DRGKontakt]') AND name = 'DF_DRGKontaktEgenskaber_dw_timestamp_insert')
   AND OBJECT_ID(N'[dim].[DF_DRGKontakt_dw_timestamp_insert]') IS NULL
    EXEC sp_rename 'dim.DF_DRGKontaktEgenskaber_dw_timestamp_insert', 'DF_DRGKontakt_dw_timestamp_insert', 'OBJECT';
GO
IF EXISTS (SELECT 1 FROM sys.default_constraints WHERE parent_object_id = OBJECT_ID(N'[dim].[DRGKontakt]') AND name = 'DF_DRGKontaktEgenskaber_dw_timestamp_update')
   AND OBJECT_ID(N'[dim].[DF_DRGKontakt_dw_timestamp_update]') IS NULL
    EXEC sp_rename 'dim.DF_DRGKontaktEgenskaber_dw_timestamp_update', 'DF_DRGKontakt_dw_timestamp_update', 'OBJECT';
GO

-- 2) DFM state, DFM run log and legacy sync watermarks
IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC(N'
        UPDATE s SET [table_name] = N''Udredningsforloeb''
        FROM [meta].[DFMState] s
        WHERE s.[schema_name] = N''dim'' AND s.[table_name] = N''UdredningsretEgenskaber''
          AND NOT EXISTS (SELECT 1 FROM [meta].[DFMState] n
                          WHERE n.[scope] = s.[scope] AND n.[target_type] = s.[target_type]
                            AND n.[schema_name] = N''dim'' AND n.[table_name] = N''Udredningsforloeb'');
        UPDATE s SET [table_name] = N''DRGKontakt''
        FROM [meta].[DFMState] s
        WHERE s.[schema_name] = N''dim'' AND s.[table_name] = N''DRGKontaktEgenskaber''
          AND NOT EXISTS (SELECT 1 FROM [meta].[DFMState] n
                          WHERE n.[scope] = s.[scope] AND n.[target_type] = s.[target_type]
                            AND n.[schema_name] = N''dim'' AND n.[table_name] = N''DRGKontakt'');
        UPDATE s SET [table_name] = N''dim_Udredningsforloeb''
        FROM [meta].[DFMState] s
        WHERE s.[schema_name] = N''stg'' AND s.[table_name] = N''dim_UdredningsretEgenskaber''
          AND NOT EXISTS (SELECT 1 FROM [meta].[DFMState] n
                          WHERE n.[scope] = s.[scope] AND n.[target_type] = s.[target_type]
                            AND n.[schema_name] = N''stg'' AND n.[table_name] = N''dim_Udredningsforloeb'');
        UPDATE s SET [table_name] = N''dim_DRGKontakt''
        FROM [meta].[DFMState] s
        WHERE s.[schema_name] = N''stg'' AND s.[table_name] = N''dim_DRGKontaktEgenskaber''
          AND NOT EXISTS (SELECT 1 FROM [meta].[DFMState] n
                          WHERE n.[scope] = s.[scope] AND n.[target_type] = s.[target_type]
                            AND n.[schema_name] = N''stg'' AND n.[table_name] = N''dim_DRGKontakt'');');
GO
IF OBJECT_ID(N'[meta].[DFMRunLog]', 'U') IS NOT NULL
    EXEC(N'
        UPDATE [meta].[DFMRunLog] SET [table_name] = N''Udredningsforloeb''
        WHERE [schema_name] = N''dim'' AND [table_name] = N''UdredningsretEgenskaber'';
        UPDATE [meta].[DFMRunLog] SET [table_name] = N''DRGKontakt''
        WHERE [schema_name] = N''dim'' AND [table_name] = N''DRGKontaktEgenskaber'';
        UPDATE [meta].[DFMRunLog] SET [table_name] = N''dim_Udredningsforloeb''
        WHERE [schema_name] = N''stg'' AND [table_name] = N''dim_UdredningsretEgenskaber'';
        UPDATE [meta].[DFMRunLog] SET [table_name] = N''dim_DRGKontakt''
        WHERE [schema_name] = N''stg'' AND [table_name] = N''dim_DRGKontaktEgenskaber'';');
GO
IF OBJECT_ID(N'[meta].[SyncWatermarks]', 'U') IS NOT NULL
    EXEC(N'
        UPDATE s SET [table_name] = N''Udredningsforloeb''
        FROM [meta].[SyncWatermarks] s
        WHERE s.[schema_name] = N''dim'' AND s.[table_name] = N''UdredningsretEgenskaber''
          AND NOT EXISTS (SELECT 1 FROM [meta].[SyncWatermarks] n
                          WHERE n.[schema_name] = N''dim'' AND n.[table_name] = N''Udredningsforloeb'');
        UPDATE s SET [table_name] = N''DRGKontakt''
        FROM [meta].[SyncWatermarks] s
        WHERE s.[schema_name] = N''dim'' AND s.[table_name] = N''DRGKontaktEgenskaber''
          AND NOT EXISTS (SELECT 1 FROM [meta].[SyncWatermarks] n
                          WHERE n.[schema_name] = N''dim'' AND n.[table_name] = N''DRGKontakt'');');
GO
