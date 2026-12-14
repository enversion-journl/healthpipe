-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- =============================================================================
-- dim.Borger: row -99 shows "Skjult"
--
-- Row -99 is the citizen that a fact row points to when the reader may not see
-- which citizen it is. Its cpr_nummer and fornavne change from MASKERET/Maskeret
-- to SKJULT/Skjult; keys and validity are unchanged.
--
-- Runs on both databases and is a no-op where the row is missing or already
-- updated. Dynamic SQL, because the column names exist only after
-- 20260924_dim_borger_fhir_patient_id.sql.
--
-- Base DDL in tables/shared_dimensions/02_dims.sql is the source for a new database.
-- =============================================================================

IF OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
   AND COL_LENGTH(N'[dim].[Borger]', N'cpr_nummer') IS NOT NULL
    EXEC(N'
        UPDATE [dim].[Borger]
        SET [cpr_nummer] = ''SKJULT'',
            [fornavne] = N''Skjult'',
            [dw_timestamp_update] = CAST(SYSUTCDATETIME() AS datetime2(0))
        WHERE [dw_sk_Borger] = -99
          AND ([cpr_nummer] = ''MASKERET'' OR [fornavne] = N''Maskeret'');
    ');
GO
