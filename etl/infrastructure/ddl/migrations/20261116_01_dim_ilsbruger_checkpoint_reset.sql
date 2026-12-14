-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261116_01_dim_ilsbruger_checkpoint_reset
--
-- stg_dim_ILSBruger læser kandidaterne til udledte brugere med
-- dim.ILSBruger's checkpoint minus to dage (meta.DFMState: staging /
-- dimension / dim / ILSBruger). Checkpointet findes fra før de udledte
-- brugere, så en planlagt delta-kørsel efter udrulningen ville kun læse
-- kandidater fra de seneste dage. Samme kørsel kan genindlæse gamle arkivrækker via en anden
-- tabels ændring: pre_stg_Varemodtagelse_ils via ordrehovedet eller
-- -linjen, pre_stg_Ordrelinje_ils via ordh eller lev, pre_stg_Ordre_ils, der
-- vælger vinderen blandt alle arkivrækker, og ILSVare-hub'en. De gamle rækker
-- bærer reserve-clean codes, som ingen kørsel har oprettet, og
-- check_ilsbruger_mapped får faktaen eller dimensionen til at fejle.
--
-- Migrationen nulstiller checkpointet til NULL med meta.usp_dfm_reset.
-- Proceduren skriver @new_value uændret, så checkpoint_value bliver NULL (ikke
-- 1900-01-01). DfmManager.get_checkpoint("dim", "ILSBruger") returnerer da
-- None, og stg_dim_ILSBruger læser alle arkivrækker i UDLEDT_KILDER uden
-- delta-filter, ad samme vej som en full_load eller en første kørsel. Den
-- første kørsel af ILSBruger-kæden efter udrulningen opretter dermed udledte
-- brugere for hele historikken, også hvis en planlagt delta-kørsel kommer før
-- den manuelle full_load. I det planlagte job (erp_daily_dfm_job) kører
-- kæden før enhver fakta eller dimension, der opløser brugere, fordi de
-- afhænger af map_ILSBruger. En manuel kørsel kører kun kæden, hvis den er
-- valgt med. dim_ILSBruger sætter checkpointet igen efter en delta- eller
-- full_load-kørsel, så kun den første kørsel læser alt. Den kørsel er
-- længere, fordi den læser udlev, ordvare, indkob, ordvlev og ordh fuldt.
--
-- Eksisterende fakta- og dimensionsrækker får ikke deres nye nøgler af denne
-- migration; det kræver en manuel full_load af faktaerne og dimensionerne med
-- stg_dim_ILSBruger -> map_ILSBruger -> dim_ILSBruger valgt i samme kørsel.
--
-- Filen kører på både staging og DSO, og dso_infra_meta opretter også
-- meta.DFMState på DSO. Nulstillingen kræver derfor, at checkpoint-rækken
-- findes. På DSO og på en database, hvor dim_ILSBruger aldrig har kørt, er
-- migrationen en no-op; dér har stg_dim_ILSBruger intet checkpoint og læser
-- alt i sin første kørsel. Findes rækken, men ikke proceduren, fejler
-- migrationen højlydt i stedet for at blive registreret som kørt uden
-- nulstilling. Alt, der rører meta.DFMState, kører som dynamisk SQL, så
-- batchen kan kompileres på en database uden tabellen.
--
-- Idempotent: en gentaget kørsel nulstiller checkpointet igen og udløser blot
-- endnu en fuld kandidatlæsning, som er korrekt men dyr -
-- meta.MigrationHistory forhindrer det.
-- ============================================================================
SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NULL
    PRINT N'Ingen meta.DFMState på denne database - intet checkpoint at nulstille.';
ELSE
    EXEC sp_executesql N'
        IF NOT EXISTS (SELECT 1 FROM [meta].[DFMState]
                       WHERE [scope] = ''staging'' AND [target_type] = ''dimension''
                         AND [schema_name] = ''dim'' AND [table_name] = ''ILSBruger'')
        BEGIN
            PRINT N''dim.ILSBruger har intet checkpoint på denne database (DSO, eller kæden har ikke kørt) - den første kørsel læser alle kandidater.'';
        END
        ELSE IF OBJECT_ID(N''[meta].[usp_dfm_reset]'', ''P'') IS NULL
        BEGIN
            THROW 50030,
                N''dim.ILSBruger har et checkpoint, men meta.usp_dfm_reset findes ikke - materialisér staging_infra_dfm før denne migration. Uden nulstillingen fejler faktaerne på reserve-clean codes, som ingen kørsel har oprettet.'',
                1;
        END
        ELSE
        BEGIN
            EXEC [meta].[usp_dfm_reset] @schema_name = ''dim'', @table_name = ''ILSBruger'',
                 @new_value = NULL,
                 @reason = N''Kandidaterne til udledte brugere læses fuldt i den første kørsel efter udrulningen.'',
                 @scope = ''staging'';
            PRINT N''dim.ILSBruger-checkpointet er nulstillet til NULL; næste kørsel af stg_dim_ILSBruger læser alle kandidater.'';
        END';
GO
