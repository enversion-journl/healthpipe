-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- populationsansvar on ref.Patient_Address_To_Borger.
--
--   * populationsansvar NVARCHAR(50) NULL. ref_patient_address_borger sets it
--     on the versions of a citizen with name and address protection, which get
--     one version per change of populationsansvar; dim_Borger reads it there.
--
-- ref.BeskyttetPatientKommune is a new table and comes from the base DDL.
-- Base DDL: tables/ref/01_tables.sql. The table is staging only, so the
-- migration is a no-op on DSO. Can be rerun.
-- ============================================================================

SET XACT_ABORT ON;
SET NOCOUNT ON;
GO

IF LOWER(DB_NAME()) NOT LIKE N'dso_basismodel%'
   AND OBJECT_ID(N'[ref].[Patient_Address_To_Borger]', 'U') IS NOT NULL
   AND COL_LENGTH(N'ref.Patient_Address_To_Borger', N'populationsansvar') IS NULL
    EXEC(N'ALTER TABLE [ref].[Patient_Address_To_Borger] ADD [populationsansvar] NVARCHAR(50) NULL;');
GO
