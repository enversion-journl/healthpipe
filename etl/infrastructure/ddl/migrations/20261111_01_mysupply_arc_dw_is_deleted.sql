-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- dw_is_deleted on the five arc.mysupply_* archives.
--
--   * dw_is_deleted BIT NOT NULL DEFAULT (0), constraint DF_<table>_dw_is_deleted.
--     dqa_arc_remediation sets it on rows whose key vanished from MySupply; the
--     archive merge clears it again (revive_soft_deleted) when the extract
--     delivers the row.
--   * No view reads these tables, so no sp_refreshview.
--
-- Base DDL: ddl/sources/mysupply/*.sql. The arc tables exist only on staging;
-- the OBJECT_ID gates make the file a no-op on DSO. Can be rerun.
-- ============================================================================

SET XACT_ABORT ON;
SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[arc].[mysupply_metadata]', 'U') IS NOT NULL
   AND COL_LENGTH(N'arc.mysupply_metadata', N'dw_is_deleted') IS NULL
    EXEC(N'ALTER TABLE [arc].[mysupply_metadata] ADD [dw_is_deleted] BIT NOT NULL
        CONSTRAINT [DF_mysupply_metadata_dw_is_deleted] DEFAULT (0);');
GO

IF OBJECT_ID(N'[arc].[mysupply_statistic_invoice_header]', 'U') IS NOT NULL
   AND COL_LENGTH(N'arc.mysupply_statistic_invoice_header', N'dw_is_deleted') IS NULL
    EXEC(N'ALTER TABLE [arc].[mysupply_statistic_invoice_header] ADD [dw_is_deleted] BIT NOT NULL
        CONSTRAINT [DF_mysupply_statistic_invoice_header_dw_is_deleted] DEFAULT (0);');
GO

IF OBJECT_ID(N'[arc].[mysupply_statistic_invoice_header_allowance_charge]', 'U') IS NOT NULL
   AND COL_LENGTH(N'arc.mysupply_statistic_invoice_header_allowance_charge', N'dw_is_deleted') IS NULL
    EXEC(N'ALTER TABLE [arc].[mysupply_statistic_invoice_header_allowance_charge] ADD [dw_is_deleted] BIT NOT NULL
        CONSTRAINT [DF_mysupply_statistic_invoice_header_allowance_charge_dw_is_deleted] DEFAULT (0);');
GO

IF OBJECT_ID(N'[arc].[mysupply_statistic_invoice_line]', 'U') IS NOT NULL
   AND COL_LENGTH(N'arc.mysupply_statistic_invoice_line', N'dw_is_deleted') IS NULL
    EXEC(N'ALTER TABLE [arc].[mysupply_statistic_invoice_line] ADD [dw_is_deleted] BIT NOT NULL
        CONSTRAINT [DF_mysupply_statistic_invoice_line_dw_is_deleted] DEFAULT (0);');
GO

IF OBJECT_ID(N'[arc].[mysupply_statistic_invoice_line_allowance_charge]', 'U') IS NOT NULL
   AND COL_LENGTH(N'arc.mysupply_statistic_invoice_line_allowance_charge', N'dw_is_deleted') IS NULL
    EXEC(N'ALTER TABLE [arc].[mysupply_statistic_invoice_line_allowance_charge] ADD [dw_is_deleted] BIT NOT NULL
        CONSTRAINT [DF_mysupply_statistic_invoice_line_allowance_charge_dw_is_deleted] DEFAULT (0);');
GO
