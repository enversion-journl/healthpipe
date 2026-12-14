-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Idempotent: widen two dim.Borger indexes for the borger keys on the DWH tables.
--
--   * IX_Dim_Borger_Temporal (dw_ek_Borger, dw_valid_from, dw_valid_to) gets
--     dw_is_deleted and populationsansvar in its INCLUDE. The lookup from a
--     fct/dm row filters on dw_is_deleted and reads populationsansvar, so
--     without them every lookup reads the clustered index as well.
--   * IX_Dim_Borger_TimestampUpdate (dw_timestamp_update) gets dw_ek_Borger in
--     its INCLUDE, so the borgers changed since a checkpoint are read from the
--     index.
--
-- Each index is rebuilt with DROP_EXISTING only while it lacks the new column,
-- so a rerun is a no-op.
--
-- Base DDL: tables/shared_dimensions/02_dims.sql. Runs on staging and DSO.
-- ============================================================================

SET XACT_ABORT ON;
SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Borger', N'populationsansvar') IS NOT NULL
   AND EXISTS (
       SELECT 1 FROM sys.indexes
       WHERE object_id = OBJECT_ID(N'[dim].[Borger]') AND name = N'IX_Dim_Borger_Temporal'
   )
   AND NOT EXISTS (
       SELECT 1
       FROM sys.indexes AS i
       JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
       JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
       WHERE i.object_id = OBJECT_ID(N'[dim].[Borger]')
         AND i.name = N'IX_Dim_Borger_Temporal'
         AND c.name = N'populationsansvar'
   )
    EXEC(N'CREATE NONCLUSTERED INDEX [IX_Dim_Borger_Temporal]
        ON [dim].[Borger] ([dw_ek_Borger] ASC, [dw_valid_from] ASC, [dw_valid_to] ASC)
        INCLUDE ([dw_sk_Borger], [dw_is_deleted], [populationsansvar])
        WITH (DROP_EXISTING = ON) ON [PRIMARY];');
GO

IF OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Borger', N'fhir_Patient_id') IS NOT NULL
   AND EXISTS (
       SELECT 1 FROM sys.indexes
       WHERE object_id = OBJECT_ID(N'[dim].[Borger]') AND name = N'IX_Dim_Borger_TimestampUpdate'
   )
   AND NOT EXISTS (
       SELECT 1
       FROM sys.indexes AS i
       JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
       JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
       WHERE i.object_id = OBJECT_ID(N'[dim].[Borger]')
         AND i.name = N'IX_Dim_Borger_TimestampUpdate'
         AND c.name = N'dw_ek_Borger'
   )
    EXEC(N'CREATE NONCLUSTERED INDEX [IX_Dim_Borger_TimestampUpdate]
        ON [dim].[Borger] ([dw_timestamp_update] ASC)
        INCLUDE ([fhir_Patient_id], [dw_ek_Borger])
        WITH (DROP_EXISTING = ON) ON [PRIMARY];');
GO
