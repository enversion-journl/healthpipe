-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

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
