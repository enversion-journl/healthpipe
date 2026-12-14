-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- ERP: Fact Views (vw_fct schema)
-- ============================================================================

-- vw_fct.Vareudlevering_ReeltForbrug
-- fct.Vareudlevering without the requisitioners in ref.RekvirentUndtagelse.
-- Anti-join ref.RekvirentUndtagelse on raw clean_code_Rekvirent (via dim.sgh/rnr).
-- Trim-only, mirroring DSA/SQL/common/ils_clean_code_shared.sql_norm_code: the
-- key must be spelled the way map.Rekvirent minted it. A view cannot import, so
-- this is a documented mirror — keep the two in step.
CREATE OR ALTER VIEW [vw_fct].[Vareudlevering_ReeltForbrug]
AS
SELECT
    v.*
FROM [fct].[Vareudlevering] v
WHERE NOT EXISTS (
    SELECT 1
    FROM [dim].[Rekvirent] d
    INNER JOIN [ref].[RekvirentUndtagelse] u
        ON u.[clean_code_Rekvirent] =
            'SGH_'
            + LTRIM(RTRIM(CAST(d.[sgh] AS NVARCHAR(50))))
            + '_RNR_'
            + LTRIM(RTRIM(CAST(d.[rnr] AS NVARCHAR(50))))
    WHERE d.[dw_ek_Rekvirent] = v.[dw_ek_Rekvirent]
      AND d.[dw_ek_Rekvirent] <> -1
      AND d.[sgh] IS NOT NULL
      AND d.[rnr] IS NOT NULL
);
GO
