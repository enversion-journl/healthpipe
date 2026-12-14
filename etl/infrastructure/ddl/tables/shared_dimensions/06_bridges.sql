-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Shared Dimensions: bridge tables (bridge.*)
--
-- bridge.PersonaleKonto: one row per fhir.Practitioner row (EPJ account or
-- SilkeborgData person) -> the person's dw_ek_Personale. A fact's staff code
-- resolves through bk_identifier_staff (case-sensitive) to the live row with
-- that code, else to the most recently updated deleted row, so a fact on a
-- closed account keeps its person; a code with no row gets dw_ek_Personale = -1:
--   f.practitioner_id COLLATE Latin1_General_BIN2 = b.bk_identifier_staff
--   ORDER BY b.dw_is_deleted, b.dw_timestamp_update DESC, b.bk_practitioner_id DESC
-- A row can move to another person (dw_ek_Personale is updated in place), and a
-- row whose fhir.Practitioner row is deleted or gone gets dw_is_deleted = 1; no
-- row is ever deleted. Same DDL on staging and DSO. Idempotent: safe to re-run.
-- ============================================================================

-- bridge.PersonaleKonto
IF NOT EXISTS (
    SELECT * FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[bridge].[PersonaleKonto]') AND type = 'U'
) BEGIN
CREATE TABLE [bridge].[PersonaleKonto] (
    [bk_practitioner_id]    NVARCHAR(255) NOT NULL,
    [bk_identifier_staff]   NVARCHAR(64)  COLLATE Latin1_General_BIN2 NULL,
    [bk_source_table]       NVARCHAR(100) NOT NULL,
    [clean_code_Personale]  NVARCHAR(300) NOT NULL,
    [dw_ek_Personale]       INT           NOT NULL CONSTRAINT [DF_PersonaleKonto_dw_ek_Personale] DEFAULT -1,
    [dw_is_deleted]         BIT           NOT NULL CONSTRAINT [DF_PersonaleKonto_dw_is_deleted] DEFAULT 0,
    [dw_timestamp_insert]   DATETIME2     NOT NULL CONSTRAINT [DF_PersonaleKonto_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
    [dw_timestamp_update]   DATETIME2     NOT NULL CONSTRAINT [DF_PersonaleKonto_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
    CONSTRAINT [PK_Bridge_PersonaleKonto] PRIMARY KEY CLUSTERED ([bk_practitioner_id] ASC)
) ON [PRIMARY];
END
GO

-- At most one live row per exact staff code.
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[bridge].[PersonaleKonto]') AND name = 'IX_Bridge_PersonaleKonto_IdentifierStaff'
)
   AND EXISTS (SELECT 1 FROM sys.objects WHERE object_id = OBJECT_ID(N'[bridge].[PersonaleKonto]') AND type = 'U')
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX [IX_Bridge_PersonaleKonto_IdentifierStaff]
    ON [bridge].[PersonaleKonto] ([bk_identifier_staff] ASC)
    INCLUDE ([dw_ek_Personale])
    WHERE [bk_identifier_staff] IS NOT NULL AND [dw_is_deleted] = 0
    ON [PRIMARY];
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[bridge].[PersonaleKonto]') AND name = 'IX_Bridge_PersonaleKonto_Personale'
)
   AND EXISTS (SELECT 1 FROM sys.objects WHERE object_id = OBJECT_ID(N'[bridge].[PersonaleKonto]') AND type = 'U')
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Bridge_PersonaleKonto_Personale]
    ON [bridge].[PersonaleKonto] ([dw_ek_Personale] ASC)
    ON [PRIMARY];
END
GO
