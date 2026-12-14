-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- The Ordre chain's dw_timestamp_* DEFAULTs read UTC.
--
-- map.Ordre, dim.Ordre, fct.Ordre and arc.ils_ordh were created after
-- 20261022_dw_timestamp_defaults_utc ran, with SYSDATETIME() DEFAULTs. This swaps
-- the clock function on those four tables only, exactly as that migration did:
-- each constraint keeps its name and its CAST, and a constraint that already
-- reads UTC is not matched, so the file can be rerun.
--
-- Base DDL: the same tables now declare SYSUTCDATETIME(). Runs on staging and
-- DSO; a table that does not exist in a database is simply not matched.
-- ============================================================================

SET XACT_ABORT ON;
GO

DECLARE @sql NVARCHAR(MAX);

SELECT @sql = STRING_AGG(
    CAST(
        N'ALTER TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name)
        + N' DROP CONSTRAINT ' + QUOTENAME(dc.name) + N'; '
        + N'ALTER TABLE ' + QUOTENAME(s.name) + N'.' + QUOTENAME(t.name)
        + N' ADD CONSTRAINT ' + QUOTENAME(dc.name) + N' DEFAULT '
        + REPLACE(dc.definition, N'sysdatetime()', N'sysutcdatetime()')
        + N' FOR ' + QUOTENAME(c.name) + N';'
        AS NVARCHAR(MAX)),
    NCHAR(10))
FROM sys.default_constraints AS dc
INNER JOIN sys.tables AS t ON t.object_id = dc.parent_object_id
INNER JOIN sys.schemas AS s ON s.schema_id = t.schema_id
INNER JOIN sys.columns AS c
    ON c.object_id = dc.parent_object_id AND c.column_id = dc.parent_column_id
WHERE c.name LIKE N'dw[_]timestamp[_]%'
  AND dc.definition LIKE N'%sysdatetime()%'
  AND (
         (s.name = N'map' AND t.name = N'Ordre')
      OR (s.name = N'dim' AND t.name = N'Ordre')
      OR (s.name = N'fct' AND t.name = N'Ordre')
      OR (s.name = N'arc' AND t.name = N'ils_ordh')
  );

IF @sql IS NOT NULL
BEGIN
    BEGIN TRANSACTION;
    EXEC sp_executesql @sql;
    COMMIT;
    PRINT 'Switched the Ordre chain dw_timestamp_* DEFAULTs to UTC';
END
GO
