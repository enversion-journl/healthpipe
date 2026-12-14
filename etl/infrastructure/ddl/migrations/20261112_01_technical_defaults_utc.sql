-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Technical DEFAULTs read UTC; DF_SFIAlias_active_from reads the Danish date.
--
-- Part 1 sets the named DEFAULTs outside dw_timestamp_* to the definition the
-- base DDL declares:
--   meta.DFMState.updated_at                              SYSUTCDATETIME()
--   meta.IFDBAktivitetsresultatRoutingDecision.decided_at SYSUTCDATETIME()
--   meta.SyncWatermarks.created_at / updated_at           SYSUTCDATETIME()
--   sec.RBOrganisationLoadLog.LoadTidspunkt               SYSUTCDATETIME()
--   codesystem.SFIAlias.active_from                       Danish date
-- A DEFAULT is replaced when its name or its clock differs from the target;
-- meta.SyncWatermarks had auto-named DEFAULTs and gets DF_<table>_<column>.
-- SFIAlias.active_from is a business date: GETDATE() gave the UTC date on
-- staging and the Danish date on DSO; both now give the Danish date.
--
-- Part 2 repeats 20261022_dw_timestamp_defaults_utc for every dw_timestamp_*
-- DEFAULT that still reads the server's local clock: ext.* tables that DSI code
-- created with GETDATE() after that migration ran. Names and CASTs are kept.
--
-- Existing rows are not rewritten; only rows inserted afterwards change. The
-- staging server runs UTC, so on staging only SFIAlias.active_from changes
-- value (between 00:00 and 01:00/02:00 Danish time). On DSO (Danish time) the
-- UTC DEFAULTs move new rows one to two hours back.
--
-- A table that does not exist in a database is not matched, and a DEFAULT that
-- already has its target name and clock is not matched, so the file can be
-- rerun. Base DDL: the same definitions under tables/. Runs on staging and DSO.
-- ============================================================================

SET XACT_ABORT ON;
GO

DECLARE @target TABLE (
    [schema_name]        SYSNAME       NOT NULL,
    [table_name]         SYSNAME       NOT NULL,
    [column_name]        SYSNAME       NOT NULL,
    [constraint_name]    SYSNAME       NOT NULL,
    [definition]         NVARCHAR(400) NOT NULL,
    [definition_pattern] NVARCHAR(100) NOT NULL
);

INSERT INTO @target
    ([schema_name], [table_name], [column_name], [constraint_name], [definition], [definition_pattern])
VALUES
    (N'meta', N'DFMState', N'updated_at', N'DF_DFMState_updated_at',
     N'(CAST(SYSUTCDATETIME() AS datetime2(0)))', N'%sysutcdatetime()%'),
    (N'meta', N'IFDBAktivitetsresultatRoutingDecision', N'decided_at',
     N'DF_IFDBAktivitetsresultatRoutingDecision_decided_at',
     N'(CAST(SYSUTCDATETIME() AS datetime2(0)))', N'%sysutcdatetime()%'),
    (N'meta', N'SyncWatermarks', N'created_at', N'DF_SyncWatermarks_created_at',
     N'(CAST(SYSUTCDATETIME() AS datetime2(0)))', N'%sysutcdatetime()%'),
    (N'meta', N'SyncWatermarks', N'updated_at', N'DF_SyncWatermarks_updated_at',
     N'(CAST(SYSUTCDATETIME() AS datetime2(0)))', N'%sysutcdatetime()%'),
    (N'sec', N'RBOrganisationLoadLog', N'LoadTidspunkt', N'DF_RBOrganisationLoadLog_LoadTidspunkt',
     N'SYSUTCDATETIME()', N'%sysutcdatetime()%'),
    (N'codesystem', N'SFIAlias', N'active_from', N'DF_SFIAlias_active_from',
     N'CAST(SYSDATETIMEOFFSET() AT TIME ZONE ''Romance Standard Time'' AS DATE)',
     N'%Romance Standard Time%');

DECLARE @named NVARCHAR(MAX);

SELECT @named = STRING_AGG(
    CAST(
        CASE
            WHEN dc.[name] IS NOT NULL
                THEN N'ALTER TABLE ' + QUOTENAME(t.[schema_name]) + N'.' + QUOTENAME(t.[table_name])
                     + N' DROP CONSTRAINT ' + QUOTENAME(dc.[name]) + N'; '
            ELSE N''
        END
        + N'ALTER TABLE ' + QUOTENAME(t.[schema_name]) + N'.' + QUOTENAME(t.[table_name])
        + N' ADD CONSTRAINT ' + QUOTENAME(t.[constraint_name]) + N' DEFAULT ' + t.[definition]
        + N' FOR ' + QUOTENAME(t.[column_name]) + N';'
        AS NVARCHAR(MAX)),
    NCHAR(10))
FROM @target AS t
INNER JOIN sys.columns AS c
    ON c.[object_id] = OBJECT_ID(QUOTENAME(t.[schema_name]) + N'.' + QUOTENAME(t.[table_name]), N'U')
   AND c.[name] = t.[column_name]
LEFT JOIN sys.default_constraints AS dc
    ON dc.[parent_object_id] = c.[object_id] AND dc.[parent_column_id] = c.[column_id]
WHERE dc.[name] IS NULL
   OR dc.[name] <> t.[constraint_name]
   OR dc.[definition] NOT LIKE t.[definition_pattern];

DECLARE @dw_timestamp NVARCHAR(MAX);

SELECT @dw_timestamp = STRING_AGG(
    CAST(
        N'ALTER TABLE ' + QUOTENAME(s.[name]) + N'.' + QUOTENAME(t.[name])
        + N' DROP CONSTRAINT ' + QUOTENAME(dc.[name]) + N'; '
        + N'ALTER TABLE ' + QUOTENAME(s.[name]) + N'.' + QUOTENAME(t.[name])
        + N' ADD CONSTRAINT ' + QUOTENAME(dc.[name]) + N' DEFAULT '
        + REPLACE(REPLACE(dc.[definition], N'sysdatetime()', N'sysutcdatetime()'),
                  N'getdate()', N'sysutcdatetime()')
        + N' FOR ' + QUOTENAME(c.[name]) + N';'
        AS NVARCHAR(MAX)),
    NCHAR(10))
FROM sys.default_constraints AS dc
INNER JOIN sys.tables AS t ON t.[object_id] = dc.[parent_object_id]
INNER JOIN sys.schemas AS s ON s.[schema_id] = t.[schema_id]
INNER JOIN sys.columns AS c
    ON c.[object_id] = dc.[parent_object_id] AND c.[column_id] = dc.[parent_column_id]
WHERE c.[name] LIKE N'dw[_]timestamp[_]%'
  AND (dc.[definition] LIKE N'%sysdatetime()%' OR dc.[definition] LIKE N'%getdate()%');

DECLARE @sql NVARCHAR(MAX) = CONCAT_WS(NCHAR(10), @named, @dw_timestamp);

IF @sql <> N''
BEGIN
    BEGIN TRANSACTION;
    EXEC sp_executesql @sql;
    COMMIT;
    PRINT 'Switched technical DEFAULTs to UTC and DF_SFIAlias_active_from to the Danish date';
END
GO
