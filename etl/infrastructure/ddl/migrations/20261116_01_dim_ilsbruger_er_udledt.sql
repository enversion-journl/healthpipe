-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Idempotent: add er_udledt to dim.ILSBruger.
-- 1 for a derived user: a user value on an ILS transaction that matches no user in
-- zz_oper. Existing rows all come from zz_oper and get the default 0.
--
-- Runs on staging and DSO; the base DDL creates the column on new databases. No view
-- reads dim.ILSBruger (vw_dim.ILSBruger was dropped in 20261105_02_drop_erp_views).

IF OBJECT_ID(N'[dim].[ILSBruger]', 'U') IS NOT NULL
   AND COL_LENGTH(N'dim.ILSBruger', N'er_udledt') IS NULL
BEGIN
    ALTER TABLE [dim].[ILSBruger]
        ADD [er_udledt] BIT NOT NULL CONSTRAINT [DF_ILSBruger_er_udledt] DEFAULT 0;
    PRINT 'Added dim.ILSBruger.er_udledt';
END
GO
