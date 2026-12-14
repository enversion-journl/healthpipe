-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261116_02_ils_leverandoer_kobling
--
-- ILS-tabellerne når leverandøren via dim.ILSLeverandoer (én række pr. ILS-
-- leverandørnummer, lnr). Leverandørens CVR nås gennem dimensionens outrigger
-- dim.ILSLeverandoer.dw_ek_Kreditor, ikke direkte fra fakta eller dimension.
--
-- 1) dim.Aftale og fct.AftaleVarePris: dw_ek_Kreditor erstattes af
--    dw_ek_ILSLeverandoer.
-- 2) fct.Vareudlevering får dw_ek_ILSLeverandoer.
-- 3) lnr fjernes fra dim.LagerbeholdningEgenskaber og
--    dim.AfdelingLagerbeholdningEgenskaber. ILS udfylder sjældent leverandøren
--    på lagerbeholdningen, og kolonnen holdt MAX(lnr) på tværs af lagerlinjer,
--    der deler egenskaber, men ikke leverandør.
-- 4) Views over de ændrede tabeller refreshes; vw_fct.Vareudlevering_ReeltForbrug
--    er SELECT * over fct.Vareudlevering.
-- 5) De nye kolonner står på -1, indtil pipelinen skriver dem:
--    - dim.Aftale: staging bærer hele billedet hver kørsel, og change-checket
--      omfatter dw_ek_ILSLeverandoer, så næste kørsel opdaterer alle aftaler.
--    - fct.AftaleVarePris: checkpointet nulstilles til NULL, så næste kørsel
--      genopbygger faktaen fuldt fra arkiverne.
--    - fct.Vareudlevering: checkpointet sættes til 1900-01-01. pre_stg læser
--      MIN af dim- og fct-checkpointet, så næste kørsel læser hele
--      arc.ils_udlev igen; MERGE'ens change guard opdaterer kun de linjer, der
--      får en leverandør. NULL ville ikke virke her: MIN springer et manglende
--      checkpoint over og ville bruge dim-checkpointet.
--    DSO-synkroniseringen (watermark på dw_timestamp_update) tager de
--    opdaterede rækker med.
--
-- Kører på både staging og DSO. Kolonneændringerne gælder begge databaser.
-- Nulstillingerne kræver, at checkpoint-rækken findes (staging, hvor assetet
-- har kørt); ellers er den første kørsel alligevel en fuld indlæsning, og
-- nulstillingen er en no-op. Idempotent.
-- ============================================================================
SET NOCOUNT ON;
GO

-- 1) dim.Aftale: dw_ek_ILSLeverandoer
IF OBJECT_ID(N'[dim].[Aftale]', 'U') IS NOT NULL
   AND NOT EXISTS (
       SELECT 1 FROM sys.columns
       WHERE object_id = OBJECT_ID(N'[dim].[Aftale]') AND name = 'dw_ek_ILSLeverandoer'
   )
BEGIN
    ALTER TABLE [dim].[Aftale]
        ADD [dw_ek_ILSLeverandoer] INT NOT NULL
            CONSTRAINT [DF_Aftale_dw_ek_ILSLeverandoer] DEFAULT -1;
    PRINT 'Added dim.Aftale.dw_ek_ILSLeverandoer';
END
GO

-- 1) dim.Aftale: dw_ek_Kreditor (NOT NULL med DEFAULT — drop constraint først)
IF OBJECT_ID(N'[dim].[Aftale]', 'U') IS NOT NULL
   AND EXISTS (
       SELECT 1 FROM sys.columns
       WHERE object_id = OBJECT_ID(N'[dim].[Aftale]') AND name = 'dw_ek_Kreditor'
   )
BEGIN
    DECLARE @df_aftale NVARCHAR(128);
    SELECT @df_aftale = dc.name
    FROM sys.default_constraints dc
    INNER JOIN sys.columns c
        ON c.default_object_id = dc.object_id
    WHERE dc.parent_object_id = OBJECT_ID(N'[dim].[Aftale]')
      AND c.name = 'dw_ek_Kreditor';

    IF @df_aftale IS NOT NULL
        EXEC('ALTER TABLE [dim].[Aftale] DROP CONSTRAINT [' + @df_aftale + ']');

    ALTER TABLE [dim].[Aftale] DROP COLUMN [dw_ek_Kreditor];
    PRINT 'Dropped dim.Aftale.dw_ek_Kreditor';
END
GO

-- 1) fct.AftaleVarePris: dw_ek_ILSLeverandoer
IF OBJECT_ID(N'[fct].[AftaleVarePris]', 'U') IS NOT NULL
   AND NOT EXISTS (
       SELECT 1 FROM sys.columns
       WHERE object_id = OBJECT_ID(N'[fct].[AftaleVarePris]') AND name = 'dw_ek_ILSLeverandoer'
   )
BEGIN
    ALTER TABLE [fct].[AftaleVarePris]
        ADD [dw_ek_ILSLeverandoer] INT NOT NULL
            CONSTRAINT [DF_AftaleVarePris_dw_ek_ILSLeverandoer] DEFAULT -1;
    PRINT 'Added fct.AftaleVarePris.dw_ek_ILSLeverandoer';
END
GO

IF OBJECT_ID(N'[fct].[AftaleVarePris]', 'U') IS NOT NULL
   AND EXISTS (
       SELECT 1 FROM sys.columns
       WHERE object_id = OBJECT_ID(N'[fct].[AftaleVarePris]') AND name = 'dw_ek_ILSLeverandoer'
   )
   AND NOT EXISTS (
       SELECT 1 FROM sys.indexes
       WHERE object_id = OBJECT_ID(N'[fct].[AftaleVarePris]')
         AND name = 'IX_Fct_AftaleVarePris_ILSLeverandoer'
   )
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Fct_AftaleVarePris_ILSLeverandoer] ON [fct].[AftaleVarePris]
    ([dw_ek_ILSLeverandoer] ASC) ON [PRIMARY];
    PRINT 'Created IX_Fct_AftaleVarePris_ILSLeverandoer';
END
GO

-- 1) fct.AftaleVarePris: dw_ek_Kreditor (NOT NULL med DEFAULT — drop constraint først)
IF OBJECT_ID(N'[fct].[AftaleVarePris]', 'U') IS NOT NULL
   AND EXISTS (
       SELECT 1 FROM sys.columns
       WHERE object_id = OBJECT_ID(N'[fct].[AftaleVarePris]') AND name = 'dw_ek_Kreditor'
   )
BEGIN
    DECLARE @df_aftalevarepris NVARCHAR(128);
    SELECT @df_aftalevarepris = dc.name
    FROM sys.default_constraints dc
    INNER JOIN sys.columns c
        ON c.default_object_id = dc.object_id
    WHERE dc.parent_object_id = OBJECT_ID(N'[fct].[AftaleVarePris]')
      AND c.name = 'dw_ek_Kreditor';

    IF @df_aftalevarepris IS NOT NULL
        EXEC('ALTER TABLE [fct].[AftaleVarePris] DROP CONSTRAINT [' + @df_aftalevarepris + ']');

    ALTER TABLE [fct].[AftaleVarePris] DROP COLUMN [dw_ek_Kreditor];
    PRINT 'Dropped fct.AftaleVarePris.dw_ek_Kreditor';
END
GO

-- 2) fct.Vareudlevering: dw_ek_ILSLeverandoer
IF OBJECT_ID(N'[fct].[Vareudlevering]', 'U') IS NOT NULL
   AND NOT EXISTS (
       SELECT 1 FROM sys.columns
       WHERE object_id = OBJECT_ID(N'[fct].[Vareudlevering]') AND name = 'dw_ek_ILSLeverandoer'
   )
BEGIN
    ALTER TABLE [fct].[Vareudlevering]
        ADD [dw_ek_ILSLeverandoer] INT NOT NULL
            CONSTRAINT [DF_Vareudlevering_dw_ek_ILSLeverandoer] DEFAULT -1;
    PRINT 'Added fct.Vareudlevering.dw_ek_ILSLeverandoer';
END
GO

IF OBJECT_ID(N'[fct].[Vareudlevering]', 'U') IS NOT NULL
   AND EXISTS (
       SELECT 1 FROM sys.columns
       WHERE object_id = OBJECT_ID(N'[fct].[Vareudlevering]') AND name = 'dw_ek_ILSLeverandoer'
   )
   AND NOT EXISTS (
       SELECT 1 FROM sys.indexes
       WHERE object_id = OBJECT_ID(N'[fct].[Vareudlevering]')
         AND name = 'IX_Fct_Vareudlevering_ILSLeverandoer'
   )
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Fct_Vareudlevering_ILSLeverandoer] ON [fct].[Vareudlevering]
    ([dw_ek_ILSLeverandoer] ASC) ON [PRIMARY];
    PRINT 'Created IX_Fct_Vareudlevering_ILSLeverandoer';
END
GO

-- 3) dim.LagerbeholdningEgenskaber: lnr (nullable, ingen DEFAULT)
IF OBJECT_ID(N'[dim].[LagerbeholdningEgenskaber]', 'U') IS NOT NULL
   AND EXISTS (
       SELECT 1 FROM sys.columns
       WHERE object_id = OBJECT_ID(N'[dim].[LagerbeholdningEgenskaber]') AND name = 'lnr'
   )
BEGIN
    ALTER TABLE [dim].[LagerbeholdningEgenskaber] DROP COLUMN [lnr];
    PRINT 'Dropped dim.LagerbeholdningEgenskaber.lnr';
END
GO

-- 3) dim.AfdelingLagerbeholdningEgenskaber: lnr (nullable, ingen DEFAULT)
IF OBJECT_ID(N'[dim].[AfdelingLagerbeholdningEgenskaber]', 'U') IS NOT NULL
   AND EXISTS (
       SELECT 1 FROM sys.columns
       WHERE object_id = OBJECT_ID(N'[dim].[AfdelingLagerbeholdningEgenskaber]') AND name = 'lnr'
   )
BEGIN
    ALTER TABLE [dim].[AfdelingLagerbeholdningEgenskaber] DROP COLUMN [lnr];
    PRINT 'Dropped dim.AfdelingLagerbeholdningEgenskaber.lnr';
END
GO

-- 4) Refresh af alle views over de ændrede tabeller. Et view, der nævner en
-- droppet kolonne, fejler her og skal rettes, før migrationen kan gå igennem.
DECLARE @refresh NVARCHAR(MAX);

SELECT @refresh = STRING_AGG(
    CAST(
        N'EXEC sp_refreshview N''' + QUOTENAME(s.name) + N'.' + QUOTENAME(v.name) + N''';'
        + N' PRINT ''Refreshed ' + s.name + N'.' + v.name + N''';'
    AS NVARCHAR(MAX)),
    NCHAR(10)
)
FROM sys.views v
JOIN sys.schemas s ON s.schema_id = v.schema_id
WHERE EXISTS (
    SELECT 1
    FROM sys.sql_expression_dependencies d
    WHERE d.referencing_id = v.object_id
      AND d.referenced_id IN (
          OBJECT_ID(N'[dim].[Aftale]'),
          OBJECT_ID(N'[fct].[AftaleVarePris]'),
          OBJECT_ID(N'[fct].[Vareudlevering]'),
          OBJECT_ID(N'[dim].[LagerbeholdningEgenskaber]'),
          OBJECT_ID(N'[dim].[AfdelingLagerbeholdningEgenskaber]')
      )
);

IF @refresh IS NOT NULL
    EXEC sys.sp_executesql @refresh;
GO

-- 5) Checkpoint-nulstillinger
IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[meta].[usp_dfm_reset]', 'P') IS NULL
    THROW 50030,
        N'meta.DFMState findes, men meta.usp_dfm_reset gør ikke - materialisér staging_infra_dfm før denne migration. Uden nulstillingen får eksisterende rækker i fct.AftaleVarePris og fct.Vareudlevering aldrig dw_ek_ILSLeverandoer.',
        1;
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NULL
    PRINT 'Ingen meta.DFMState på denne database - intet checkpoint at nulstille.';
ELSE
    EXEC sp_executesql N'
        DECLARE @reason NVARCHAR(200) = N''Eksisterende rækker skal have dw_ek_ILSLeverandoer.'';

        IF EXISTS (SELECT 1 FROM [meta].[DFMState] WHERE [scope] = ''staging''
                   AND [target_type] = ''fact'' AND [schema_name] = ''fct''
                   AND [table_name] = ''AftaleVarePris'')
        BEGIN
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fct'', @table_name = ''AftaleVarePris'',
                 @new_value = NULL, @reason = @reason, @scope = ''staging'';
            PRINT ''fct.AftaleVarePris-checkpointet nulstillet - næste kørsel genopbygger faktaen fuldt.'';
        END

        IF EXISTS (SELECT 1 FROM [meta].[DFMState] WHERE [scope] = ''staging''
                   AND [target_type] = ''fact'' AND [schema_name] = ''fct''
                   AND [table_name] = ''Vareudlevering'')
        BEGIN
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fct'', @table_name = ''Vareudlevering'',
                 @new_value = ''1900-01-01 00:00:00'', @reason = @reason, @scope = ''staging'';
            PRINT ''fct.Vareudlevering-checkpointet sat til 1900-01-01 - næste kørsel læser hele arc.ils_udlev.'';
        END
    ';
GO
