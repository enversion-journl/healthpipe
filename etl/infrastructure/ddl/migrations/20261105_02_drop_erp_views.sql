-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Migration: drop the ERP views that should not exist, and
-- sec.BeskytDimLeverandoervare_v1
--
-- The views are removed from the repo and are not recreated. Of the ERP views
-- only vw_fct.Vareudlevering_ReeltForbrug and vw_dim.Dato stay. ReeltForbrug
-- read vw_fct.Vareudlevering, so it is re-issued first with the definition in
-- views/erp/02_vw_fct.sql, which reads fct.Vareudlevering.
--
-- sec.BeskytDimLeverandoervare_v1 masked the free-text columns of
-- vw_dim.Leverandoervare, its only caller, so it goes with the view.
--
-- The views only exist on DSO, the function on both. A drop of an object that
-- is not there is a no-op, and so is a re-run. Runs on staging and DSO.
IF OBJECT_ID(N'[vw_fct].[Vareudlevering_ReeltForbrug]', 'V') IS NOT NULL
    EXEC(N'CREATE OR ALTER VIEW [vw_fct].[Vareudlevering_ReeltForbrug]
AS
SELECT
    v.*
FROM [fct].[Vareudlevering] v
WHERE NOT EXISTS (
    SELECT 1
    FROM [dim].[Rekvirent] d
    INNER JOIN [ref].[RekvirentUndtagelse] u
        ON u.[clean_code_Rekvirent] =
            ''SGH_''
            + LTRIM(RTRIM(CAST(d.[sgh] AS NVARCHAR(50))))
            + ''_RNR_''
            + LTRIM(RTRIM(CAST(d.[rnr] AS NVARCHAR(50))))
    WHERE d.[dw_ek_Rekvirent] = v.[dw_ek_Rekvirent]
      AND d.[dw_ek_Rekvirent] <> -1
      AND d.[sgh] IS NOT NULL
      AND d.[rnr] IS NOT NULL
)');
GO
IF OBJECT_ID(N'[vw_fct].[Faktura]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[Faktura];
GO
IF OBJECT_ID(N'[vw_fct].[Fakturalinje]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[Fakturalinje];
GO
IF OBJECT_ID(N'[vw_fct].[Postering]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[Postering];
GO
IF OBJECT_ID(N'[vw_fct].[Vareudlevering]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[Vareudlevering];
GO
IF OBJECT_ID(N'[vw_fct].[Ordre]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[Ordre];
GO
IF OBJECT_ID(N'[vw_fct].[Lagerbeholdning]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[Lagerbeholdning];
GO
IF OBJECT_ID(N'[vw_fct].[AfdelingLagerbeholdning]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[AfdelingLagerbeholdning];
GO
IF OBJECT_ID(N'[vw_fct].[Finanskladdelinje]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[Finanskladdelinje];
GO
IF OBJECT_ID(N'[vw_fct].[Budget]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[Budget];
GO
IF OBJECT_ID(N'[vw_fct].[AftaleVarePris]', 'V') IS NOT NULL
    DROP VIEW [vw_fct].[AftaleVarePris];
GO
IF OBJECT_ID(N'[vw_dim].[EAN]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[EAN];
GO
IF OBJECT_ID(N'[vw_dim].[Postering]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Postering];
GO
IF OBJECT_ID(N'[vw_dim].[Kontoplan]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Kontoplan];
GO
IF OBJECT_ID(N'[vw_dim].[Kreditor]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Kreditor];
GO
IF OBJECT_ID(N'[vw_dim].[Aftale]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Aftale];
GO
IF OBJECT_ID(N'[vw_dim].[ILSLeverandoer]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[ILSLeverandoer];
GO
IF OBJECT_ID(N'[vw_dim].[Vareudlevering]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Vareudlevering];
GO
IF OBJECT_ID(N'[vw_dim].[Ordre]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Ordre];
GO
IF OBJECT_ID(N'[vw_dim].[Faktura]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Faktura];
GO
IF OBJECT_ID(N'[vw_dim].[Lager]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Lager];
GO
IF OBJECT_ID(N'[vw_dim].[ILSBruger]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[ILSBruger];
GO
IF OBJECT_ID(N'[vw_dim].[Finanskladde]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Finanskladde];
GO
IF OBJECT_ID(N'[vw_dim].[BudgetEgenskaber]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[BudgetEgenskaber];
GO
IF OBJECT_ID(N'[vw_dim].[UNSPSC]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[UNSPSC];
GO
IF OBJECT_ID(N'[vw_dim].[Leverandoervare]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Leverandoervare];
GO
IF OBJECT_ID(N'[vw_dim].[Fakturalinje]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Fakturalinje];
GO
IF OBJECT_ID(N'[vw_dim].[Finanskladdelinje]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Finanskladdelinje];
GO
IF OBJECT_ID(N'[vw_dim].[Rekvirent]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Rekvirent];
GO
IF OBJECT_ID(N'[vw_dim].[Okosted]', 'V') IS NOT NULL
    DROP VIEW [vw_dim].[Okosted];
GO
IF OBJECT_ID(N'[vw_bridge].[LeverandoervareILSVare]', 'V') IS NOT NULL
    DROP VIEW [vw_bridge].[LeverandoervareILSVare];
GO
IF OBJECT_ID(N'[sec].[BeskytDimLeverandoervare_v1]', 'IF') IS NOT NULL
    DROP FUNCTION [sec].[BeskytDimLeverandoervare_v1];
GO
