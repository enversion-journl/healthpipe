-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- dim.SHAK: add kode_niveau1..4 / navn_niveau1..4.
--
-- The columns hold the unfolded dw_ek_SHAK_parent chain (niveau1 = root,
-- normally sygehus), as on dim.Organisation. They are appended after
-- dw_timestamp_update, the same position the base DDL in tables/erp/02_dims.sql
-- gives them.
--
-- dim_SHAK fills the values on its next run; it updates every row, so the
-- watermark sync carries them to DSO. No view reads dim.SHAK.
--
-- Idempotent. Runs on staging and DSO.
-- ============================================================================

IF OBJECT_ID(N'[dim].[SHAK]', 'U') IS NOT NULL
   AND COL_LENGTH(N'[dim].[SHAK]', N'kode_niveau1') IS NULL
BEGIN
    ALTER TABLE [dim].[SHAK] ADD
        [kode_niveau1] [varchar](50) NULL,
        [navn_niveau1] [nvarchar](500) NULL,
        [kode_niveau2] [varchar](50) NULL,
        [navn_niveau2] [nvarchar](500) NULL,
        [kode_niveau3] [varchar](50) NULL,
        [navn_niveau3] [nvarchar](500) NULL,
        [kode_niveau4] [varchar](50) NULL,
        [navn_niveau4] [nvarchar](500) NULL;
END
GO
