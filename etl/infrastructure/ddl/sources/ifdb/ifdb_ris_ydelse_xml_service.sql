-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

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
