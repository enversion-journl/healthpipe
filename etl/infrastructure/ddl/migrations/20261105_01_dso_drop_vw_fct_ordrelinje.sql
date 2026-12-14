-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Drops vw_fct.Ordrelinje.
--
-- The base model creates no views on DSO, and the base DDL no longer declares
-- vw_fct.Ordrelinje. A database that already holds the view keeps it until this
-- file drops it. Runs on staging and DSO; where the view does not exist the file
-- does nothing, so it can be rerun.
-- ============================================================================

IF OBJECT_ID(N'[vw_fct].[Ordrelinje]', N'V') IS NOT NULL
    DROP VIEW [vw_fct].[Ordrelinje];
GO
