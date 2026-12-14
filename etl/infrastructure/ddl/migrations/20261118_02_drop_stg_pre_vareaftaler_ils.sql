-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261118_02_drop_stg_pre_vareaftaler_ils
--
-- The asset pre_stg_Vareaftaler_ils is removed. stg_dim_Aftale_ils reads the
-- agreement headers directly from arc.ils_lafth, and no other asset read
-- stg.pre_vareaftaler_ils. This migration drops the orphaned staging table,
-- which the asset rebuilt with DROP + SELECT INTO on every run.
--
-- On DSO, dso_migrations skips the batch because stg is one of
-- DSO_EXCLUDED_SCHEMAS.
--
-- Idempotent: safe to re-run.
-- ============================================================================

DROP TABLE IF EXISTS [stg].[pre_vareaftaler_ils];
