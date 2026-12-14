-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Migration: drop dim.Postering.ref_ledgertrans_id
--
-- dim.Postering carried the SydAX LedgerTrans id twice, as ref_ledgertrans_id
-- and bk_ref_ledgertrans_id, both cast from the same source column. The
-- business key bk_ref_ledgertrans_id stays.
--
-- Guarded on the column, so a re-run is a no-op. Runs on staging and DSO.
SET QUOTED_IDENTIFIER ON;
GO

IF OBJECT_ID(N'[dim].[Postering]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.Postering', N'ref_ledgertrans_id') IS NOT NULL
    ALTER TABLE [dim].[Postering] DROP COLUMN [ref_ledgertrans_id];
GO
