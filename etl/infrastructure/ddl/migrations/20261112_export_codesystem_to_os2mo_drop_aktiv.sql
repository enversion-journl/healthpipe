-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- export.CodesystemToOs2mo loses [aktiv].
--
--   * The OS2mo file no longer carries aktiv (agreed with Magenta, 2026-11-11),
--     and the export no longer reads it. The table's other debugging columns
--     (dw_is_deleted_codesystem and the two _codesystem timestamps) stay.
--   * [aktiv] was created without a DEFAULT, so there is no constraint to drop.
--   * No view reads this table, so no sp_refreshview.
--
-- Base DDL: ddl/tables/export/00_codesystem_to_os2mo.sql. The table exists only
-- on staging; the OBJECT_ID gate makes the file a no-op on DSO. Can be rerun.
-- ============================================================================

SET XACT_ABORT ON;
SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[export].[CodesystemToOs2mo]', 'U') IS NOT NULL
   AND COL_LENGTH(N'export.CodesystemToOs2mo', N'aktiv') IS NOT NULL
    EXEC(N'ALTER TABLE [export].[CodesystemToOs2mo] DROP COLUMN [aktiv];');
GO
