-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- ERP: Dimension Views (vw_dim schema)
--
-- vw_dim.Dato presents dim.Dato under Danish display headings.
-- ============================================================================

-- vw_dim.Dato
CREATE OR ALTER VIEW [vw_dim].[Dato]
AS
SELECT
    [dw_ek_Dato] AS [Dato ID],
    [dato] AS [Dato],
    [aar] AS [År],
    [aar_startdato] AS [Års startdato],
    [aar_slutdato] AS [Års slutdato],
    [aar_afsluttet] AS [År afsluttet],
    [kvartal_id] AS [Kvartal ID],
    [kvartal] AS [Kvartal],
    [kvartal_startdato] AS [Kvartals startdato],
    [kvartal_slutdato] AS [Kvartals slutdato],
    [kvartal_afsluttet] AS [Kvartal afsluttet],
    [kvartal_aar_id] AS [Kvartal og år ID],
    [kvartal_aar] AS [Kvartal og år],
    [maaned_id] AS [Måned ID],
    [maaned_lang] AS [Måned (lang)],
    [maaned] AS [Måned],
    [maaned_startdato] AS [Måneds startdato],
    [maaned_slutdato] AS [Måneds slutdato],
    [maaned_afsluttet] AS [Måned afsluttet],
    [maaned_aar_id] AS [Måned og år ID],
    [maaned_aar] AS [Måned og år],
    [uge_id] AS [Uge ID],
    [uge] AS [Uge],
    [uge_startdato] AS [Uges startdato],
    [uge_slutdato] AS [Uges slutdato],
    [uge_afsluttet] AS [Uge afsluttet],
    [uge_aar_id] AS [Uge og år ID],
    [uge_aar] AS [Uge og år],
    [dag_aar] AS [Dag i året],
    [dag_kvartal] AS [Dag i kvartalet],
    [dag_maaned] AS [Dag i måneden],
    [dag_uge] AS [Dag i ugen],
    [ugedag_lang] AS [Ugedag (lang)],
    [ugedag] AS [Ugedag],
    [er_hverdag] AS [Er hverdag],
    [hverdag_weekend] AS [Hverdag/Weekend],
    [er_helligdag] AS [Er helligdag],
    [helligdag] AS [Helligdag],
    [aar_antal_dage] AS [Antal dage i året],
    [kvartal_antal_dage] AS [Antal dage i kvartalet],
    [maaned_antal_dage] AS [Antal dage i måneden],
    [aar_relativ] AS [Antal år fra i dag],
    [kvartal_relativ] AS [Antal kvartaler fra i dag],
    [maaned_relativ] AS [Antal måneder fra i dag],
    [uge_relativ] AS [Antal uger fra i dag],
    [dag_relativ] AS [Antal dage fra i dag],
    [er_beredskabshelligdag] AS [Er beredskabshelligdag],
    [beredskabshelligdag] AS [Beredskabshelligdag]
FROM [dim].[Dato];
GO
