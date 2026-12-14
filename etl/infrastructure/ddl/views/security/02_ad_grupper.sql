-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Security: AD groups and members (sec schema, DSO)
--
-- One row per (group, user); a group without members gives one row with
-- bruger NULL. Shows who has access to which personal data, so no user group
-- or role is granted SELECT: DBA/operations only.
-- ============================================================================

CREATE OR ALTER VIEW [sec].[ADGruppeMedlemskab]
AS
SELECT
    g.[gruppe],
    g.[gruppetype],
    g.[Sikkerhedsdomaene],
    g.[Rolle],
    g.[Populationsansvar],
    g.[SOR_kode],
    m.[bruger],
    m.[medlem_via]
FROM [sec].[ADGruppe] AS g
LEFT JOIN [sec].[ADGruppeMedlem] AS m
    ON m.[gruppe] = g.[gruppe];
GO
