-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261202_01_arc_omkostningssted_hierarki_blad_noegle
--
-- Rekey arc.sydax_omkostningssted_hierarki from (Kildesystem,
-- OmkostningsstedHierarkiId, StartDateTime) to (Kildesystem, blad_noegle,
-- StartDateTime). The reasons are in
-- etl/docs/source_systems/sydax/arkiv/omkostningssted_hierarki_noegle_beslutningsnotat.md.
-- The new table also has dw_is_deleted, which marks a path the source no longer delivers.
--
-- The archive holds no history worth keeping: StartDateTime is 1900-01-01 on every
-- row, and the content behind each id changed every night. While the table still
-- lacks blad_noegle, it is dropped, and staging_infra_source_sydax (which runs after
-- migrations) recreates it with the new key. The table is a full load, so the next
-- run of ext_sydax_omkostningssted_hierarki and arc_sydax_omkostningssted_hierarki
-- refills it; the table carries no checkpoint to reset.
--
-- WARNING: the table is empty until that run. Do not materialise cs_okosted or the
-- four SydAX readers of the table in between.
--
-- On DSO, dso_migrations skips the batch because arc is one of
-- DSO_EXCLUDED_SCHEMAS.
--
-- Idempotent: once the table has blad_noegle the guard is false.
-- ============================================================================

IF OBJECT_ID(N'[arc].[sydax_omkostningssted_hierarki]', 'U') IS NOT NULL
   AND COL_LENGTH(N'arc.sydax_omkostningssted_hierarki', N'blad_noegle') IS NULL
    DROP TABLE [arc].[sydax_omkostningssted_hierarki];
GO
