-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- dim.SHAKAlike: add kode_niveau1..5 / navn_niveau1..5.
--
-- The columns hold the unfolded dw_ek_SHAKAlike_parent chain (niveau1 = root),
-- as on dim.Organisation. They are appended after dw_timestamp_update, the
-- same position the base DDL in tables/erp/02_dims.sql gives them.
--
-- dim_SHAKAlike fills the values on its next run; it updates every row, so the
-- watermark sync carries them to DSO. No view reads dim.SHAKAlike.
--
-- Idempotent. Runs on staging and DSO.
-- ============================================================================

IF OBJECT_ID(N'[dim].[SHAKAlike]', 'U') IS NOT NULL
   AND COL_LENGTH(N'[dim].[SHAKAlike]', N'kode_niveau1') IS NULL
BEGIN
    ALTER TABLE [dim].[SHAKAlike] ADD
        [kode_niveau1] [varchar](50) NULL,
        [navn_niveau1] [nvarchar](500) NULL,
        [kode_niveau2] [varchar](50) NULL,
        [navn_niveau2] [nvarchar](500) NULL,
        [kode_niveau3] [varchar](50) NULL,
        [navn_niveau3] [nvarchar](500) NULL,
        [kode_niveau4] [varchar](50) NULL,
        [navn_niveau4] [nvarchar](500) NULL,
        [kode_niveau5] [varchar](50) NULL,
        [navn_niveau5] [nvarchar](500) NULL;
END
GO
