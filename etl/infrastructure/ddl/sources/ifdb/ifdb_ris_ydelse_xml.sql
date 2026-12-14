-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Archive: IFDB RIS-ydelse XML, unpacked
--
-- Derived from arc.ifdb_ris_ydelse.XML by arc_ris_ydelse_xml_ifdb. The rows hold
-- exactly what the RIS XML parser returns for one parent row, so the FHIR
-- builders can read them instead of parsing the CLOB again. Layout and
-- encoding: DSI/oracle/ifdb_xml/ris_ydelse_codec.py.
--
-- ifdb_ris_ydelse_xml:                        one row per parent OBJEKT_ID (outcome,
--                                             messages, row-level clinical fields).
-- ifdb_ris_ydelse_xml_service:                one row per service group, in
--                                             ifdb_ris_ydelse_xml_service.sql.
-- ifdb_ris_ydelse_xml_service_tillaegskode:   one row per tillaegskode, in
--                                             ifdb_ris_ydelse_xml_service_tillaegskode.sql.
--
-- Values taken from the XML are NVARCHAR(MAX): their length is not bounded by
-- the source, and nothing is cut. A row-field column is NULL exactly when the
-- parser leaves that key out. *_WARNING / STRICT_ERROR hold the parser's own
-- message with a placeholder where the OBJEKT_ID goes.
-- ============================================================================


-- ----------------------------------------------------------------------------
-- arc.ifdb_ris_ydelse_xml  (header: one row per parent)
-- ----------------------------------------------------------------------------

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'ifdb_ris_ydelse_xml'
)
BEGIN
    CREATE TABLE [arc].[ifdb_ris_ydelse_xml] (
        [OBJEKT_ID]                                NVARCHAR(50)    NOT NULL,
        [PARSE_OUTCOME]                            VARCHAR(10)     NOT NULL,
        [IS_MALFORMED]                             BIT             NOT NULL,
        [PARSE_ERROR]                              NVARCHAR(MAX)   NULL,
        [STRICT_ERROR]                             NVARCHAR(MAX)   NULL,
        [SERVICES_WARNING]                         NVARCHAR(MAX)   NULL,
        [ROW_FIELDS_WARNING]                       NVARCHAR(MAX)   NULL,
        [SERVICE_COUNT]                            INT             NOT NULL,

        -- Row-level clinical fields (NULL = key absent from the parser's dict)
        [DIAGNOSE_KODE]                            NVARCHAR(MAX)   NULL,
        [DIAGNOSE_TYPE]                            NVARCHAR(MAX)   NULL,
        [REKVISITION_START]                        NVARCHAR(MAX)   NULL,
        [PRIORITET]                                NVARCHAR(MAX)   NULL,
        [REKVIRENT_INSTITUTION]                    NVARCHAR(MAX)   NULL,
        [REKVIRENT_AFDELING]                       NVARCHAR(MAX)   NULL,
        [REKVIRENT_TYPE]                           NVARCHAR(MAX)   NULL,
        [PRODUCENT_INSTITUTION]                    NVARCHAR(MAX)   NULL,
        [PRODUCENT_AFDELING]                       NVARCHAR(MAX)   NULL,
        [PRODUCENT_TYPE]                           NVARCHAR(MAX)   NULL,
        [KONTAKT_STARTTIDSPUNKT]                   NVARCHAR(MAX)   NULL,
        [KONTAKT_TYPE]                             NVARCHAR(MAX)   NULL,
        [KONTAKT_HENVISNINGSMAADE]                 NVARCHAR(MAX)   NULL,
        [KONTAKT_AFSLUTNINGSMAADE]                 NVARCHAR(MAX)   NULL,
        [KONTAKT_PSYKIATRISK]                      NVARCHAR(MAX)   NULL,
        [KONTAKT_BEHANDLINGSANSVARLIG_INSTITUTION] NVARCHAR(MAX)   NULL,
        [KONTAKT_BEHANDLINGSANSVARLIG_AFDELING]    NVARCHAR(MAX)   NULL,

        -- Parent's dw_timestamp_update when it was unpacked (staleness guard)
        [SRC_DW_TIMESTAMP_UPDATE]                  DATETIME2(0)    NOT NULL,

        -- DWH audit columns (dw_is_deleted copied from the parent)
        [dw_timestamp_insert]                      DATETIME2(0)    NOT NULL,
        [dw_timestamp_update]                      DATETIME2(0)    NOT NULL,
        [dw_is_deleted]                            BIT             NOT NULL CONSTRAINT [DF_ifdb_ris_ydelse_xml_dw_is_deleted] DEFAULT (0),

        CONSTRAINT [PK_arc_ris_ydelse_xml_ifdb]
            PRIMARY KEY CLUSTERED ([OBJEKT_ID]) WITH (DATA_COMPRESSION=PAGE)
    );
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_ris_ydelse_xml_ifdb_DW_Timestamp_Update'
      AND object_id = OBJECT_ID(N'[arc].[ifdb_ris_ydelse_xml]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_ris_ydelse_xml_ifdb_DW_Timestamp_Update]
        ON [arc].[ifdb_ris_ydelse_xml] ([dw_timestamp_update] DESC) WITH (DATA_COMPRESSION=PAGE);
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_ris_ydelse_xml_ifdb_SRC_DW_Timestamp_Update'
      AND object_id = OBJECT_ID(N'[arc].[ifdb_ris_ydelse_xml]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_ris_ydelse_xml_ifdb_SRC_DW_Timestamp_Update]
        ON [arc].[ifdb_ris_ydelse_xml] ([SRC_DW_TIMESTAMP_UPDATE] DESC) WITH (DATA_COMPRESSION=PAGE);
END
GO
