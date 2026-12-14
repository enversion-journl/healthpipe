-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- dim.Okosted: add kode_niveau1..20 / navn_niveau1..20.
--
-- The columns hold the unfolded dw_ek_Okosted_parent chain (niveau1 = root),
-- as on dim.Organisation; kode_niveau is the raw SydAX nummer. They are
-- appended after dw_timestamp_update, the same position the base DDL in
-- tables/erp/02_dims.sql gives them.
--
-- dim_Okosted fills the values on its next run; it updates every row, so the
-- watermark sync carries them to DSO.
--
-- Idempotent. Runs on staging and DSO.
-- ============================================================================

IF OBJECT_ID(N'[dim].[Okosted]', 'U') IS NOT NULL
   AND COL_LENGTH(N'[dim].[Okosted]', N'kode_niveau1') IS NULL
BEGIN
    ALTER TABLE [dim].[Okosted] ADD
        [kode_niveau1] [varchar](100) NULL,
        [navn_niveau1] [nvarchar](500) NULL,
        [kode_niveau2] [varchar](100) NULL,
        [navn_niveau2] [nvarchar](500) NULL,
        [kode_niveau3] [varchar](100) NULL,
        [navn_niveau3] [nvarchar](500) NULL,
        [kode_niveau4] [varchar](100) NULL,
        [navn_niveau4] [nvarchar](500) NULL,
        [kode_niveau5] [varchar](100) NULL,
        [navn_niveau5] [nvarchar](500) NULL,
        [kode_niveau6] [varchar](100) NULL,
        [navn_niveau6] [nvarchar](500) NULL,
        [kode_niveau7] [varchar](100) NULL,
        [navn_niveau7] [nvarchar](500) NULL,
        [kode_niveau8] [varchar](100) NULL,
        [navn_niveau8] [nvarchar](500) NULL,
        [kode_niveau9] [varchar](100) NULL,
        [navn_niveau9] [nvarchar](500) NULL,
        [kode_niveau10] [varchar](100) NULL,
        [navn_niveau10] [nvarchar](500) NULL,
        [kode_niveau11] [varchar](100) NULL,
        [navn_niveau11] [nvarchar](500) NULL,
        [kode_niveau12] [varchar](100) NULL,
        [navn_niveau12] [nvarchar](500) NULL,
        [kode_niveau13] [varchar](100) NULL,
        [navn_niveau13] [nvarchar](500) NULL,
        [kode_niveau14] [varchar](100) NULL,
        [navn_niveau14] [nvarchar](500) NULL,
        [kode_niveau15] [varchar](100) NULL,
        [navn_niveau15] [nvarchar](500) NULL,
        [kode_niveau16] [varchar](100) NULL,
        [navn_niveau16] [nvarchar](500) NULL,
        [kode_niveau17] [varchar](100) NULL,
        [navn_niveau17] [nvarchar](500) NULL,
        [kode_niveau18] [varchar](100) NULL,
        [navn_niveau18] [nvarchar](500) NULL,
        [kode_niveau19] [varchar](100) NULL,
        [navn_niveau19] [nvarchar](500) NULL,
        [kode_niveau20] [varchar](100) NULL,
        [navn_niveau20] [nvarchar](500) NULL;
END
GO
