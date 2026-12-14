-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Archive: BOM_IFDB (Unknown domain — RESSOURCE)
--
-- 1:1 reflection of BOM_IFDB Oracle source tables plus DWH audit columns.
--
-- bom_ifdb_ressource:                 Full load
-- ============================================================================

-- ----------------------------------------------------------------------------
-- arc.bom_ifdb_ressource  ( 20 source columns)
-- ----------------------------------------------------------------------------

IF
    NOT EXISTS (
        SELECT 1 FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'bom_ifdb_ressource'
    )
    BEGIN
        CREATE TABLE [arc].[bom_ifdb_ressource] (

            [RESSOURCEOID] NVARCHAR(50) NOT NULL,
            [KORTNAVN] NVARCHAR(50) NULL,
            [NAVN] NVARCHAR(50) NULL,
            [START_KLOKKEN_MSM] NVARCHAR(100) NULL,
            [SLUT_KLOKKEN_MSM] NVARCHAR(100) NULL,
            [UPDATEID] NVARCHAR(50) NULL,
            [LASTMODIFIED] NVARCHAR(100) NULL,
            [LASTMODIFIEDBY] NVARCHAR(50) NULL,
            [RESSOURCEGRUPPEOID] NVARCHAR(50) NULL,
            [OPRETTETDATOTID] NVARCHAR(100) NULL,
            [CLOSEDATE] NVARCHAR(100) NULL,
            [PERSONALE_COLUMNA_BRUGER_DN] NVARCHAR(512) NULL,
            [LOKATION_STUETEKST] NVARCHAR(50) NULL,
            [GUID] NVARCHAR(50) NULL,
            [LOKATION_MOEDESTED_STEDOID] NVARCHAR(50) NULL,
            [LOKATION_PATIENTVEJLEDNING] NVARCHAR(122) NULL,
            [LOKATION_KALDELOKALITETOID] NVARCHAR(50) NULL,
            [RESSOURCEGRUPPE_TYPE] NVARCHAR(50) NULL,
            [LOKATION_GLN_VAERDI] NVARCHAR(50) NULL,

            -- DWH audit columns
            [dw_timestamp_insert] DATETIME2(0) NOT NULL,
            [dw_timestamp_update] DATETIME2(0) NOT NULL,
            [dw_is_deleted] BIT NOT NULL CONSTRAINT [DF_bom_ifdb_ressource_dw_is_deleted] DEFAULT (0),

            CONSTRAINT [PK_arc_bom_ifdb_ressource]
            PRIMARY KEY CLUSTERED (RESSOURCEOID)
        );
    END
GO

IF
    NOT EXISTS (
        SELECT 1 FROM sys.indexes
        WHERE
            name = 'IX_arc_bom_ifdb_ressource_DW_Timestamp_Update'
            AND object_id = OBJECT_ID(N'[arc].[bom_ifdb_ressource]')
    )
    BEGIN
        CREATE NONCLUSTERED INDEX [IX_arc_bom_ifdb_ressource_DW_Timestamp_Update]
            ON [arc].[bom_ifdb_ressource] ([dw_timestamp_update] DESC);
    END
GO
