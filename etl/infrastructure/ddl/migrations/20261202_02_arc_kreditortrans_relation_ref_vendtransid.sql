-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261202_02_arc_kreditortrans_relation_ref_vendtransid
--
-- Rekey arc.sydax_finanspostering_kreditortrans_relation from (Kildesystem,
-- ref_LedgertransId, KreditortransaktionId) to (Kildesystem, ref_LedgertransId,
-- ref_VendTransId). The RDW renumbers KreditortransaktionId on every reload, so
-- the old key gave a posting a new bridge row for every night in the extract
-- lookback, and only the newest row still matched arc.sydax_kreditortransaktion.
-- ref_VendTransId is the AX key of the transaction; the extract joins it in from
-- Kreditor.Kreditortransaktion in the same snapshot.
--
-- The existing rows cannot be rekeyed: each KreditortransaktionId belongs to the
-- night it was extracted. While the table still lacks ref_VendTransId, it is
-- dropped, and staging_infra_source_sydax (which runs after migrations) recreates
-- it with the new key.
--
-- The table holds only what later runs extract. A delta run refills the lookback
-- window; ext_sydax_finanspostering_kreditortrans_relation and
-- arc_sydax_finanspostering_kreditortrans_relation with mode full_load refill it
-- completely.
--
-- On DSO, dso_migrations skips the batch because arc is one of
-- DSO_EXCLUDED_SCHEMAS.
--
-- Idempotent: once the table has ref_VendTransId the guard is false.
-- ============================================================================

IF OBJECT_ID(N'[arc].[sydax_finanspostering_kreditortrans_relation]', 'U') IS NOT NULL
   AND COL_LENGTH(N'arc.sydax_finanspostering_kreditortrans_relation', N'ref_VendTransId') IS NULL
    DROP TABLE [arc].[sydax_finanspostering_kreditortrans_relation];
GO
