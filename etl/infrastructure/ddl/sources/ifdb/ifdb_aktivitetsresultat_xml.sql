-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Archive: IFDB Aktivitetsresultat XML, unpacked
--
-- Derived from arc.ifdb_aktivitetsresultat.XML by arc_aktivitetsresultat_xml_ifdb.
-- The rows hold exactly what the XML parser returns for one parent row, so the
-- FHIR builders can read them instead of parsing the CLOB again. Layout and
-- encoding: DSI/oracle/ifdb_xml/aktivitetsresultat_codec.py.
--
-- ifdb_aktivitetsresultat_xml:          one row per parent OBJEKT_ID (parse outcome
--                                       + Kontekst fields + derived document values);
--                                       replaced per parent.
-- ifdb_aktivitetsresultat_xml_element:  one row per parsed row, in
--                                       ifdb_aktivitetsresultat_xml_element.sql.
--
-- Free text and the '#'-joined hierarchy strings are NVARCHAR(MAX); names, codes
-- and ids are NVARCHAR(4000). The writer refuses a value that does not fit
-- rather than truncating it.
-- ============================================================================


-- ----------------------------------------------------------------------------
-- arc.ifdb_aktivitetsresultat_xml  (header: one row per parent)
-- ----------------------------------------------------------------------------

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'ifdb_aktivitetsresultat_xml'
)
BEGIN
    CREATE TABLE [arc].[ifdb_aktivitetsresultat_xml] (
        [OBJEKT_ID]                NVARCHAR(50)    NOT NULL,
        [AKTIVITETS_ID]            BIGINT          NULL,
        [PARSE_OUTCOME]            VARCHAR(10)     NOT NULL,
        [PARSE_ERROR]              NVARCHAR(MAX)   NULL,
        [ROW_COUNT]                INT             NOT NULL,

        -- Kontekst (NULL unless PARSE_OUTCOME = 'PARSED'); *_TIDSPUNKT is isoformat() text
        [OPRETTET_BRUGER]          NVARCHAR(4000)  NULL,
        [OPRETTET_PERS_ID]         NVARCHAR(4000)  NULL,
        [OPRETTET_ROLLE]           NVARCHAR(4000)  NULL,
        [OPRETTET_ADM_ENHED]       NVARCHAR(4000)  NULL,
        [OPRETTET_ADM_ENHED_ID]    NVARCHAR(4000)  NULL,
        [OPRETTET_TIDSPUNKT]       NVARCHAR(64)    NULL,
        [OPRETTET_TIDSSTEMPEL]     BIGINT          NULL,
        [AENDRET_BRUGER]           NVARCHAR(4000)  NULL,
        [AENDRET_PERS_ID]          NVARCHAR(4000)  NULL,
        [AENDRET_ROLLE]            NVARCHAR(4000)  NULL,
        [AENDRET_ADM_ENHED]        NVARCHAR(4000)  NULL,
        [AENDRET_ADM_ENHED_ID]     NVARCHAR(4000)  NULL,
        [AENDRET_TIDSPUNKT]        NVARCHAR(64)    NULL,
        [AENDRET_TIDSSTEMPEL]      BIGINT          NULL,
        [BESLUTTET_BRUGER]         NVARCHAR(4000)  NULL,
        [BESLUTTET_PERS_ID]        NVARCHAR(4000)  NULL,
        [BESLUTTET_ROLLE]          NVARCHAR(4000)  NULL,
        [BESLUTTET_ADM_ENHED]      NVARCHAR(4000)  NULL,
        [BESLUTTET_ADM_ENHED_ID]   NVARCHAR(4000)  NULL,
        [BESLUTTET_TIDSPUNKT]      NVARCHAR(64)    NULL,
        [BESLUTTET_TIDSSTEMPEL]    BIGINT          NULL,
        [KONTEKST_STATUS]          NVARCHAR(4000)  NULL,

        -- Derived at unpack time: the parent MODELLERINGSNAVN the SFI codes were
        -- built with, the document-level value flag, and the derivation error
        -- (NULL when the derivation succeeded; HAS_VALUE_BEARING_ROWS is then NULL)
        [SFI_MODEL_NAME]           NVARCHAR(512)   NULL,
        [HAS_VALUE_BEARING_ROWS]   BIT             NULL,
        [DERIVATION_ERROR]         NVARCHAR(MAX)   NULL,

        -- Parent's dw_timestamp_update when it was unpacked (staleness guard)
        [SRC_DW_TIMESTAMP_UPDATE]  DATETIME2(0)    NOT NULL,

        -- DWH audit columns (dw_is_deleted copied from the parent)
        [dw_timestamp_insert]      DATETIME2(0)    NOT NULL,
        [dw_timestamp_update]      DATETIME2(0)    NOT NULL,
        [dw_is_deleted]            BIT             NOT NULL CONSTRAINT [DF_ifdb_aktivitetsresultat_xml_dw_is_deleted] DEFAULT (0),

        CONSTRAINT [PK_arc_aktivitetsresultat_xml_ifdb]
            PRIMARY KEY CLUSTERED ([OBJEKT_ID]) WITH (DATA_COMPRESSION=PAGE)
    );
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_aktivitetsresultat_xml_ifdb_DW_Timestamp_Update'
      AND object_id = OBJECT_ID(N'[arc].[ifdb_aktivitetsresultat_xml]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_aktivitetsresultat_xml_ifdb_DW_Timestamp_Update]
        ON [arc].[ifdb_aktivitetsresultat_xml] ([dw_timestamp_update] DESC) WITH (DATA_COMPRESSION=PAGE);
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_aktivitetsresultat_xml_ifdb_SRC_DW_Timestamp_Update'
      AND object_id = OBJECT_ID(N'[arc].[ifdb_aktivitetsresultat_xml]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_aktivitetsresultat_xml_ifdb_SRC_DW_Timestamp_Update]
        ON [arc].[ifdb_aktivitetsresultat_xml] ([SRC_DW_TIMESTAMP_UPDATE] DESC) WITH (DATA_COMPRESSION=PAGE);
END
GO
