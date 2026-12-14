-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Migration: dim.ean / map.ean -> dim.EAN / map.EAN
--
-- The 20260708 naming overhaul lowercased the EAN tables by mistake. EAN is an
-- acronym and stays ALL-CAPS in a PascalCase table name.
--
-- 1) The tables, their index names and their default-constraint names are
--    renamed. The system-named PK on dim.EAN is left alone.
-- 2) DFM state, DFM run log and sync watermark rows for dim/map, and the DQA
--    subject, follow the new name so checkpoints and history carry over.
--    The codesystem 'ean' rows are a different object and are not touched.
--
-- Consumers that query dim.ean keep working: name resolution is
-- case-insensitive. Every rename is guarded case-sensitively, so a fresh
-- database and a re-run are no-ops. Runs on staging and DSO.
SET QUOTED_IDENTIFIER ON;
GO

-- 1) Tables
IF EXISTS (SELECT 1 FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = 'dim' AND t.name COLLATE Latin1_General_100_CS_AS = 'ean')
    EXEC sp_rename 'dim.ean', 'EAN';
GO
IF EXISTS (SELECT 1 FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = 'map' AND t.name COLLATE Latin1_General_100_CS_AS = 'ean')
    EXEC sp_rename 'map.ean', 'EAN';
GO

-- Index names
IF EXISTS (SELECT 1 FROM sys.indexes i JOIN sys.tables t ON t.object_id = i.object_id JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = 'dim' AND t.name = 'EAN' AND i.name COLLATE Latin1_General_100_CS_AS = 'IX_dim_ean_ean')
    EXEC sp_rename 'dim.EAN.IX_dim_ean_ean', 'IX_dim_EAN_ean', 'INDEX';
GO
IF EXISTS (SELECT 1 FROM sys.indexes i JOIN sys.tables t ON t.object_id = i.object_id JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = 'map' AND t.name = 'EAN' AND i.name COLLATE Latin1_General_100_CS_AS = 'PK_Map_ean')
    EXEC sp_rename 'map.EAN.PK_Map_ean', 'PK_Map_EAN', 'INDEX';
GO
IF EXISTS (SELECT 1 FROM sys.indexes i JOIN sys.tables t ON t.object_id = i.object_id JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = 'map' AND t.name = 'EAN' AND i.name COLLATE Latin1_General_100_CS_AS = 'IX_map_ean_clean_code')
    EXEC sp_rename 'map.EAN.IX_map_ean_clean_code', 'IX_map_EAN_clean_code', 'INDEX';
GO

-- Default-constraint names
IF EXISTS (SELECT 1 FROM sys.default_constraints dc JOIN sys.schemas s ON s.schema_id = dc.schema_id WHERE s.name = 'dim' AND dc.name COLLATE Latin1_General_100_CS_AS = 'DF_ean_dw_timestamp_insert')
    EXEC sp_rename 'dim.DF_ean_dw_timestamp_insert', 'DF_EAN_dw_timestamp_insert', 'OBJECT';
GO
IF EXISTS (SELECT 1 FROM sys.default_constraints dc JOIN sys.schemas s ON s.schema_id = dc.schema_id WHERE s.name = 'dim' AND dc.name COLLATE Latin1_General_100_CS_AS = 'DF_ean_dw_timestamp_update')
    EXEC sp_rename 'dim.DF_ean_dw_timestamp_update', 'DF_EAN_dw_timestamp_update', 'OBJECT';
GO
IF EXISTS (SELECT 1 FROM sys.default_constraints dc JOIN sys.schemas s ON s.schema_id = dc.schema_id WHERE s.name = 'map' AND dc.name COLLATE Latin1_General_100_CS_AS = 'DF_ean_dw_timestamp_insert')
    EXEC sp_rename 'map.DF_ean_dw_timestamp_insert', 'DF_EAN_dw_timestamp_insert', 'OBJECT';
GO
IF EXISTS (SELECT 1 FROM sys.default_constraints dc JOIN sys.schemas s ON s.schema_id = dc.schema_id WHERE s.name = 'map' AND dc.name COLLATE Latin1_General_100_CS_AS = 'DF_ean_dw_timestamp_update')
    EXEC sp_rename 'map.DF_ean_dw_timestamp_update', 'DF_EAN_dw_timestamp_update', 'OBJECT';
GO

-- 2) DFM state, run log, sync watermarks and DQA subject
IF OBJECT_ID('meta.DFMState', 'U') IS NOT NULL
    EXEC('UPDATE meta.DFMState SET table_name = ''EAN'' WHERE schema_name IN (''dim'', ''map'') AND table_name COLLATE Latin1_General_100_CS_AS = ''ean''');
GO
IF OBJECT_ID('meta.DFMRunLog', 'U') IS NOT NULL
    EXEC('UPDATE meta.DFMRunLog SET table_name = ''EAN'' WHERE schema_name IN (''dim'', ''map'') AND table_name COLLATE Latin1_General_100_CS_AS = ''ean''');
GO
IF OBJECT_ID('meta.SyncWatermarks', 'U') IS NOT NULL
    EXEC('UPDATE meta.SyncWatermarks SET table_name = ''EAN'' WHERE schema_name IN (''dim'', ''map'') AND table_name COLLATE Latin1_General_100_CS_AS = ''ean''');
GO
IF OBJECT_ID('dqa.Results', 'U') IS NOT NULL
    EXEC('UPDATE dqa.Results SET subject = ''dim.EAN'' WHERE subject COLLATE Latin1_General_100_CS_AS = ''dim.ean''');
GO
