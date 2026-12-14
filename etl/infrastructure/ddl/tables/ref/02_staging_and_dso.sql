-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Reference tables: staging and DSO
--
-- staging_infra_ref and dso_infra_ref both load this file; dso_infra_ref loads
-- nothing else. A ref table belongs here only when an asset fills it on DSO;
-- every other ref table goes in 01_tables.sql.
--
--   * ref.RekvirentUndtagelse        — ILS rekvUndtagne exclusion list for reelt
--                                      forbrug (rå CleanCode PK). Synced by
--                                      dso_sync_ref_RekvirentUndtagelse.
--   * ref.KommuneToPopulationsansvar — municipality to the hospital with
--                                      population responsibility. Written to
--                                      both databases by ref_KommuneToPopulationsansvar.
--   * ref.ILSAendringslog            — ILS dbo.changelog as-is (one row per
--                                      change event, raw key without FK). Synced
--                                      by dso_sync_ref_ILSAendringslog.
-- ============================================================================

-- ============================================================================
-- ref.RekvirentUndtagelse — ILS exclusion list for "reelt forbrug"
--
-- Source: arc.ils_rekvundtagne LEFT JOIN arc.ils_rekv (navn) + map.Rekvirent
-- (dw_ek when present). Orphans stay on the list with dw_ek_Rekvirent NULL.
--
-- PK is clean_code_Rekvirent (SGH_{sgh}_RNR_{rnr} with a raw rnr), matching
-- stg_dim_Rekvirent / DSA/SQL/common/ils_clean_code_shared — never padded,
-- never RIGHT(...,4)-truncated.
-- ============================================================================
IF NOT EXISTS (
    SELECT * FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[RekvirentUndtagelse]') AND type = 'U'
)
BEGIN
    CREATE TABLE [ref].[RekvirentUndtagelse] (
        [clean_code_Rekvirent] VARCHAR(100)  NOT NULL,
        [sgh]                  VARCHAR(8)    NOT NULL,
        [rnr]                  VARCHAR(16)   NOT NULL,
        [navn]                 VARCHAR(80)   NULL,
        [navn_manuelt]         VARCHAR(80)   NULL,
        [dw_ek_Rekvirent]      INT           NULL,
        [dw_timestamp_insert]  DATETIME2(0)  NOT NULL
            CONSTRAINT [DF_RekvirentUndtagelse_dw_timestamp_insert]
            DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update]  DATETIME2(0)  NOT NULL
            CONSTRAINT [DF_RekvirentUndtagelse_dw_timestamp_update]
            DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_RekvirentUndtagelse]
            PRIMARY KEY CLUSTERED ([clean_code_Rekvirent] ASC),
        CONSTRAINT [UQ_Ref_RekvirentUndtagelse_SghRnr]
            UNIQUE ([sgh], [rnr])
    ) ON [PRIMARY];
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[ref].[RekvirentUndtagelse]')
      AND name = 'IX_Ref_RekvirentUndtagelse_DW_EK'
)
   AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[RekvirentUndtagelse]') AND type = 'U'
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Ref_RekvirentUndtagelse_DW_EK]
        ON [ref].[RekvirentUndtagelse] ([dw_ek_Rekvirent] ASC)
        WHERE [dw_ek_Rekvirent] IS NOT NULL;
END
GO

-- ============================================================================
-- ref.KommuneToPopulationsansvar — the hospital with population responsibility
-- per municipality
--
-- A hospital is responsible for the citizens living in the municipalities that
-- belong to it. kommunekode is the four-digit municipality code. The rows are a
-- full snapshot of the mapping in ref_KommuneToPopulationsansvar; dim_Borger
-- joins each version's municipality to this table.
-- ============================================================================

IF NOT EXISTS (
    SELECT * FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[KommuneToPopulationsansvar]') AND type = 'U'
)
BEGIN
    CREATE TABLE [ref].[KommuneToPopulationsansvar] (
        [kommunekode]          VARCHAR(4)    NOT NULL,
        [populationsansvar]    NVARCHAR(50)  NOT NULL,
        [dw_timestamp_insert]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_KommuneToPopulationsansvar_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_KommuneToPopulationsansvar_dw_timestamp_update] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_KommuneToPopulationsansvar] PRIMARY KEY CLUSTERED ([kommunekode] ASC)
    ) ON [PRIMARY];
END
GO

-- ============================================================================
-- ref.ILSAendringslog — ILS change log (dbo.changelog) as-is
--
-- Source: arc.ils_changelog. One table for every tabelnavn, not split per
-- tabelnavn, so tables added to the source log flow through on their own.
-- noegle is the raw primaernoegle without FK resolution: its meaning depends
-- on tabelnavn (some combine it with feltnavn/feltlabel). Resolution against
-- dimensions (e.g. vare -> dim.ILSVare) belongs in views on top.
--
-- tidspunkt is the source klok (seconds after midnight) as 'hh:mm:ss'.
-- ============================================================================
IF NOT EXISTS (
    SELECT * FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[ILSAendringslog]') AND type = 'U'
)
BEGIN
    CREATE TABLE [ref].[ILSAendringslog] (
        [prrowid]              VARCHAR(36)   NOT NULL,
        [tabelnavn]            VARCHAR(40)   NULL,
        [noegle]               VARCHAR(30)   NULL,
        [feltnavn]             VARCHAR(30)   NULL,
        [feltlabel]            VARCHAR(60)   NULL,
        [fra]                  VARCHAR(40)   NULL,
        [til]                  VARCHAR(30)   NULL,
        [opret]                BIT           NULL,
        [ajourfoert_af]        VARCHAR(6)    NULL,
        [dato]                 DATE          NULL,
        [tidspunkt]            CHAR(8)       NULL,
        [dw_timestamp_insert]  DATETIME2(0)  NOT NULL
            CONSTRAINT [DF_ILSAendringslog_dw_timestamp_insert]
            DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update]  DATETIME2(0)  NOT NULL
            CONSTRAINT [DF_ILSAendringslog_dw_timestamp_update]
            DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_ILSAendringslog]
            PRIMARY KEY CLUSTERED ([prrowid] ASC)
    ) ON [PRIMARY];
END
GO

-- Watermark for the DSO sync (mode='watermark' on dw_timestamp_update).
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[ref].[ILSAendringslog]')
      AND name = 'IX_Ref_ILSAendringslog_DW_Timestamp_Update'
)
   AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[ILSAendringslog]') AND type = 'U'
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Ref_ILSAendringslog_DW_Timestamp_Update]
        ON [ref].[ILSAendringslog] ([dw_timestamp_update] DESC);
END
GO

-- Point-in-time lookups filter on tabelnavn + noegle (e.g. a vare's basisenhed).
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[ref].[ILSAendringslog]')
      AND name = 'IX_Ref_ILSAendringslog_tabelnavn_noegle'
)
   AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[ILSAendringslog]') AND type = 'U'
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Ref_ILSAendringslog_tabelnavn_noegle]
        ON [ref].[ILSAendringslog] ([tabelnavn] ASC, [noegle] ASC, [dato] ASC, [tidspunkt] ASC);
END
GO
