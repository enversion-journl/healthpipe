-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Shared Dimensions: Map Tables
--
-- map.Personale: assigns dw_ek_Personale once per staff person. The person key
-- (clean_code_Personale) is REGIONSID_<RegionsId> or PRACTITIONER_<practitioner_id>;
-- it never holds a CPR number. Insert-only: rows are never updated or deleted.
--
-- There is no map.Borger: dw_ek_Borger is assigned by ref.PatientToBorger
-- (see infrastructure/ddl/tables/ref/01_tables.sql).
--
-- Staging only: the DSO asset skips every batch that names the map schema.
-- Idempotent: safe to re-run.
-- ============================================================================

-- map.Personale
IF NOT EXISTS (
    SELECT * FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[map].[Personale]') AND type = 'U'
) BEGIN
CREATE TABLE [map].[Personale] (
    [dw_ek_Personale]       INT IDENTITY(1, 1) NOT NULL,
    [clean_code_Personale]  NVARCHAR(300)      NOT NULL,
    [dw_timestamp_insert]   DATETIME2          NOT NULL CONSTRAINT [DF_Personale_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
    [dw_timestamp_update]   DATETIME2          NOT NULL CONSTRAINT [DF_Personale_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
    CONSTRAINT [PK_Map_Personale] PRIMARY KEY CLUSTERED ([clean_code_Personale] ASC)
) ON [PRIMARY];
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[map].[Personale]') AND name = 'IX_Map_Personale_DW_EK'
) AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[map].[Personale]') AND type = 'U'
)
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX [IX_Map_Personale_DW_EK]
    ON [map].[Personale] ([dw_ek_Personale] ASC)
    INCLUDE ([clean_code_Personale])
    ON [PRIMARY];
END
GO

-- map.Personale sentinel (the dim.Personale sentinel is in 02_dims.sql)
-- Dynamic SQL avoids compile-time column resolution.
IF NOT EXISTS (SELECT 1 FROM [map].[Personale] WHERE [dw_ek_Personale] = -1)
BEGIN
    EXEC('
        SET IDENTITY_INSERT [map].[Personale] ON;
        INSERT INTO [map].[Personale] ([dw_ek_Personale], [clean_code_Personale])
        VALUES (-1, N''UNKNOWN'');
        SET IDENTITY_INSERT [map].[Personale] OFF;
    ');
END
GO
