-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Idempotent: create the archive tables that hold the unpacked IFDB XML.
--
-- arc.ifdb_aktivitetsresultat_xml / _xml_element: what the aktivitetsresultat XML parser
-- returns, per parent and per parser row, plus the derived values.
-- arc.ifdb_ris_ydelse_xml / _xml_service / _xml_service_tillaegskode: what the RIS-ydelse
-- XML parser returns.
--
-- Same definitions as sources/ifdb/ifdb_aktivitetsresultat_xml*.sql and
-- sources/ifdb/ifdb_ris_ydelse_xml*.sql; every statement is guarded, so running both is safe.

-- ---------------------------------------------------------------------------
-- from sources/ifdb/ifdb_aktivitetsresultat_xml.sql
-- ---------------------------------------------------------------------------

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

GO

-- ---------------------------------------------------------------------------
-- from sources/ifdb/ifdb_aktivitetsresultat_xml_element.sql
-- ---------------------------------------------------------------------------

-- ============================================================================
-- Archive: IFDB Aktivitetsresultat XML, unpacked — element rows
--
-- One row per row the XML parser returns for a parent; ROW_SEQ is the 0-based
-- position in the parser's list (the order is part of the data). Beside the
-- parser's fields, each row carries the values the FHIR builders derive from it
-- (DSI/oracle/ifdb_xml/aktivitetsresultat_derivations.py). Written and
-- replaced per parent together with arc.ifdb_aktivitetsresultat_xml (see
-- ifdb_aktivitetsresultat_xml.sql and
-- DSI/oracle/ifdb_xml/aktivitetsresultat_codec.py).
--
-- Free text and the '#'-joined hierarchy strings are NVARCHAR(MAX); names, codes
-- and ids are NVARCHAR(4000). The writer refuses a value that does not fit
-- rather than truncating it.
-- ============================================================================


-- ----------------------------------------------------------------------------
-- arc.ifdb_aktivitetsresultat_xml_element  (one row per parsed row)
-- ----------------------------------------------------------------------------

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'ifdb_aktivitetsresultat_xml_element'
)
BEGIN
    CREATE TABLE [arc].[ifdb_aktivitetsresultat_xml_element] (
        [OBJEKT_ID]                       NVARCHAR(50)    NOT NULL,
        [ROW_SEQ]                         INT             NOT NULL,
        [ELEMENT_NUMMER]                  INT             NULL,
        [KLYNGE_ID]                       INT             NULL,
        [KLYNGE_ID_HIERARKI]              NVARCHAR(MAX)   NULL,
        [KLYNGE_NIVEAU]                   INT             NOT NULL,
        [KLYNGE_NAVNE]                    NVARCHAR(MAX)   NULL,
        [KLYNGE_LEDETEKSTER]              NVARCHAR(MAX)   NULL,
        [KLYNGE_PARENT_ID]                INT             NULL,
        [REPETITION_ID]                   INT             NULL,
        [REPETITION_ID_HIERARKI]          NVARCHAR(MAX)   NULL,
        [REPETITION_NIVEAU]               INT             NOT NULL,
        [HIERARKI]                        NVARCHAR(MAX)   NULL,
        [OVERSKRIFT]                      NVARCHAR(MAX)   NULL,
        [LEDETEKST]                       NVARCHAR(MAX)   NULL,
        [TYPE]                            NVARCHAR(4000)  NULL,
        [KLADDE]                          NVARCHAR(4000)  NULL,
        [KLYNGE_NAVN]                     NVARCHAR(4000)  NULL,
        [KLYNGE_LEDETEKST]                NVARCHAR(MAX)   NULL,
        [KLYNGE_VALG_LEDETEKST]           NVARCHAR(MAX)   NULL,
        [KLYNGE_TYPE]                     NVARCHAR(4000)  NULL,
        [ELEMENT_NAVN]                    NVARCHAR(4000)  NULL,
        [ELEMENT_LEDETEKST]               NVARCHAR(MAX)   NULL,
        [ELEMENT_VAERDI]                  NVARCHAR(MAX)   NULL,
        [ELEMENT_ELEMENT_ID]              NVARCHAR(4000)  NULL,
        [ELEMENT_KODE]                    NVARCHAR(4000)  NULL,
        [ELEMENT_ORIGINAL_KODE]           NVARCHAR(4000)  NULL,
        [ELEMENT_ADMINISTRATIV_ENHED_ID]  NVARCHAR(4000)  NULL,
        [ELEMENT_PERS_ID]                 NVARCHAR(4000)  NULL,
        [ELEMENT_TYPE]                    NVARCHAR(4000)  NULL,
        [ELEMENT_MOID]                    NVARCHAR(4000)  NULL,
        [RAEKKE_TYPE]                     NVARCHAR(4000)  NULL,
        [XML_STATUS]                      INT             NOT NULL,
        [XML_STATUS_TEXT]                 NVARCHAR(4000)  NULL,

        -- Derived at unpack time with the FHIR builders' own functions (all NULL
        -- when the parent's DERIVATION_ERROR is set). SFI_CODE/SFI_STATUS: Element
        -- and Selektion rows; SFI_UNIT/SFI_PATH: SFI datapoint rows.
        [SFI_CODE]                        NVARCHAR(MAX)   NULL,
        [SFI_STATUS]                      NVARCHAR(10)    NULL,
        [SFI_DATATYPE]                    NVARCHAR(16)    NULL,
        [IS_SFI_DATAPOINT]                BIT             NULL,
        [SFI_UNIT]                        NVARCHAR(16)    NULL,
        [SFI_PATH]                        NVARCHAR(MAX)   NULL,
        [IS_VALUE_CARRYING]               BIT             NULL,
        [IS_NUMERIC_SFI]                  BIT             NULL,
        [XML_DIAGNOSIS_CODE]              NVARCHAR(MAX)   NULL,
        [VALUE_TILLAEGSKODE]              NVARCHAR(16)    NULL,

        -- DWH audit columns
        [dw_timestamp_insert]             DATETIME2(0)    NOT NULL,
        [dw_timestamp_update]             DATETIME2(0)    NOT NULL,

        CONSTRAINT [PK_arc_aktivitetsresultat_xml_element_ifdb]
            PRIMARY KEY CLUSTERED ([OBJEKT_ID], [ROW_SEQ]) WITH (DATA_COMPRESSION=PAGE)
    );
END
GO

GO

-- ---------------------------------------------------------------------------
-- from sources/ifdb/ifdb_ris_ydelse_xml.sql
-- ---------------------------------------------------------------------------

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

GO

-- ---------------------------------------------------------------------------
-- from sources/ifdb/ifdb_ris_ydelse_xml_service.sql
-- ---------------------------------------------------------------------------

-- ============================================================================
-- Archive: IFDB RIS-ydelse XML, unpacked — service groups
--
-- One row per service group the RIS XML parser returns for a parent;
-- SERVICE_SEQ is the 0-based position in the parser's list (the order is part
-- of the data), ELEMENT_NUMMER the parser's own 1-based service number.
-- Written and replaced per parent together with arc.ifdb_ris_ydelse_xml (see
-- ifdb_ris_ydelse_xml.sql and DSI/oracle/ifdb_xml/ris_ydelse_codec.py).
-- ============================================================================


-- ----------------------------------------------------------------------------
-- arc.ifdb_ris_ydelse_xml_service  (one row per service group)
-- ----------------------------------------------------------------------------

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'ifdb_ris_ydelse_xml_service'
)
BEGIN
    CREATE TABLE [arc].[ifdb_ris_ydelse_xml_service] (
        [OBJEKT_ID]                NVARCHAR(50)    NOT NULL,
        [SERVICE_SEQ]              INT             NOT NULL,
        [ELEMENT_NUMMER]           INT             NOT NULL,
        [PRIMARY_CODE]             NVARCHAR(MAX)   NULL,
        [TILLAEGSKODE_COUNT]       INT             NOT NULL,

        -- DWH audit columns
        [dw_timestamp_insert]      DATETIME2(0)    NOT NULL,
        [dw_timestamp_update]      DATETIME2(0)    NOT NULL,

        CONSTRAINT [PK_arc_ris_ydelse_xml_service_ifdb]
            PRIMARY KEY CLUSTERED ([OBJEKT_ID], [SERVICE_SEQ]) WITH (DATA_COMPRESSION=PAGE)
    );
END
GO

GO

-- ---------------------------------------------------------------------------
-- from sources/ifdb/ifdb_ris_ydelse_xml_service_tillaegskode.sql
-- ---------------------------------------------------------------------------

-- ============================================================================
-- Archive: IFDB RIS-ydelse XML, unpacked — tillaegskoder per service group
--
-- One row per tillaegskode of a service group; SEQ is the 0-based position in
-- the group's list (the order is part of the data). Written and replaced per
-- parent together with arc.ifdb_ris_ydelse_xml (see ifdb_ris_ydelse_xml.sql and
-- DSI/oracle/ifdb_xml/ris_ydelse_codec.py).
-- ============================================================================


-- ----------------------------------------------------------------------------
-- arc.ifdb_ris_ydelse_xml_service_tillaegskode  (one row per tillaegskode)
-- ----------------------------------------------------------------------------

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'ifdb_ris_ydelse_xml_service_tillaegskode'
)
BEGIN
    CREATE TABLE [arc].[ifdb_ris_ydelse_xml_service_tillaegskode] (
        [OBJEKT_ID]                NVARCHAR(50)    NOT NULL,
        [SERVICE_SEQ]              INT             NOT NULL,
        [SEQ]                      INT             NOT NULL,
        [TILLAEGSKODE]             NVARCHAR(MAX)   NOT NULL,

        -- DWH audit columns
        [dw_timestamp_insert]      DATETIME2(0)    NOT NULL,
        [dw_timestamp_update]      DATETIME2(0)    NOT NULL,

        CONSTRAINT [PK_arc_ris_ydelse_xml_service_tillaegskode_ifdb]
            PRIMARY KEY CLUSTERED ([OBJEKT_ID], [SERVICE_SEQ], [SEQ]) WITH (DATA_COMPRESSION=PAGE)
    );
END
GO

GO
