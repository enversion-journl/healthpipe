-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Security: Dimension Views (vw_dim schema)
--
-- Security-focused views for PII masking and scoped organization access.
-- ============================================================================

-- vw_dim.Borger (always masked)
CREATE OR ALTER VIEW [vw_dim].[Borger]
AS
SELECT
    [DW_EK_Borger],
    [DW_SK_Borger],
    -- Masked fields (always hidden)
    [CPR]               = CAST([DW_EK_Borger] AS NVARCHAR(10)),  -- Pseudonymized (INT key)
    [Fornavne]          = N'[MASKERET]',
    [Efternavn]         = N'[MASKERET]',
    [Adresseringsnavn]  = N'[MASKERET]',
    -- Non-sensitive fields
    [koen_navn],
    [active],
    [Deceased],
    [dw_valid_from],
    [dw_valid_to],
    [dw_is_current],
    [dw_is_deleted],
    [dw_timestamp_insert],
    [dw_timestamp_update],
    -- Security metadata
    [DPASikkerhed] = 'KB'  -- Kolonnebegrænset
FROM [dim].[Borger];
GO

-- vw_dim.Organisation
CREATE OR ALTER VIEW [vw_dim].[Organisation]
AS
SELECT
    [dw_ek_Organisation],
    [dw_ek_Organisation_parent],
    [fhir_Organization_id],
    [kode],
    [kode_parent],
    [navn],
    [aktiv],
    [hierarki_niveau],
    [kode_niveau1],
    [navn_niveau1],
    [kode_niveau2],
    [navn_niveau2],
    [kode_niveau3],
    [navn_niveau3],
    [kode_niveau4],
    [navn_niveau4],
    [kode_niveau5],
    [navn_niveau5],
    [kode_niveau6],
    [navn_niveau6],
    [kode_niveau7],
    [navn_niveau7],
    [kode_niveau8],
    [navn_niveau8],
    [kode_niveau9],
    [navn_niveau9],
    [dw_is_deleted],
    [dw_timestamp_insert],
    [dw_timestamp_update]
FROM [dim].[Organisation];
GO
