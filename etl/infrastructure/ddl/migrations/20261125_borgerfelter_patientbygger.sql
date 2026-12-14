-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Citizen fields through the Patient builder: CPR status code and date, date of death,
-- current spouse, parish of the current address, EPJ's date of legal gender change, and
-- street name and postcode on the historical CPR addresses.
--
-- New columns:
--   arc.ifdb_patient       JURIDISK_KOEN_SKIFTE_DATO (from IFDB.PATIENT_OPLYSNINGER_COLUMNA)
--   fhir.Patient           person_status_code, person_status_date,
--                          legal_gender_change_date, parish_code, parish_name
--   fhir.Patient_Address   parish_code, parish_name
--   dim.Borger             statuskode, statusdato, doedsdato, juridisk_koensskifte_dato,
--                          aegtefaelle_cpr_nummer (sogn_id and sognenavn exist already)
-- The new table fhir.RelatedPerson (the spouse, read by dim.Borger) comes from
-- tables/fhir/01_tables.sql on both databases.
-- The new tables ref.CPRAdresseUUID and ref.CPRVejadresse (staging only) come from
-- tables/ref/01_tables.sql. full_infrastructure_setup fills them in the same run as this
-- migration, and cpr_ingest_job keeps them current. A Patient run that finds them missing or
-- empty fails without moving its checkpoint and builds the persons on its next run.
--
-- Versions built from history rows marked Æ are retired below (see that block).
--
-- Filling existing citizens is left to the ordinary runs through the DFM state:
--   arc / ifdb_patient     reset to 1900-01-01: the next archive run reads the source table
--                          again and stamps only the rows whose new column has a value.
--   fhir_server / Patient  reset to 1900-01-01: the next EPJ Patient run rebuilds every
--                          person with an EPJ row. Every write through the Patient write
--                          point carries the CPR register's contribution as well, so the
--                          register's fields and the historical addresses' streets
--                          arrive in the same rebuild.
-- SQL-on-FHIR picks the rebuilt resources up by ts, and dim.Borger by the last_updated
-- stamps on the ref tables. A person known only from the register and a stub source, without
-- an EPJ row, gets the fields at the register's next change for that person.
--
-- Runs against both databases. The archive and the DFM state live in staging only; the
-- other statements are guarded on the table existing and are no-ops where it does not.
-- The file fails before any change if meta.DFMState exists without meta.usp_dfm_reset.
-- ============================================================================
SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[meta].[usp_dfm_reset]', 'P') IS NULL
    THROW 50013,
        N'meta.DFMState exists but meta.usp_dfm_reset does not - materialise staging_infra_dfm before this migration. Without the resets, existing citizens keep NULL in the new columns.',
        1;
GO

IF OBJECT_ID(N'[arc].[ifdb_patient]', 'U') IS NOT NULL
   AND COL_LENGTH('arc.ifdb_patient', 'JURIDISK_KOEN_SKIFTE_DATO') IS NULL
    ALTER TABLE [arc].[ifdb_patient] ADD [JURIDISK_KOEN_SKIFTE_DATO] NVARCHAR(100) NULL;
GO

IF OBJECT_ID(N'[fhir].[Patient]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.Patient', 'person_status_code') IS NULL
    ALTER TABLE [fhir].[Patient] ADD [person_status_code] NVARCHAR(2) NULL;
GO

IF OBJECT_ID(N'[fhir].[Patient]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.Patient', 'person_status_date') IS NULL
    ALTER TABLE [fhir].[Patient] ADD [person_status_date] DATE NULL;
GO

IF OBJECT_ID(N'[fhir].[Patient]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.Patient', 'legal_gender_change_date') IS NULL
    ALTER TABLE [fhir].[Patient] ADD [legal_gender_change_date] DATE NULL;
GO

IF OBJECT_ID(N'[fhir].[Patient]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.Patient', 'parish_code') IS NULL
    ALTER TABLE [fhir].[Patient] ADD [parish_code] NVARCHAR(4) NULL;
GO

IF OBJECT_ID(N'[fhir].[Patient]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.Patient', 'parish_name') IS NULL
    ALTER TABLE [fhir].[Patient] ADD [parish_name] NVARCHAR(60) NULL;
GO

IF OBJECT_ID(N'[fhir].[Patient_Address]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.Patient_Address', 'parish_code') IS NULL
    ALTER TABLE [fhir].[Patient_Address] ADD [parish_code] NVARCHAR(4) NULL;
GO

IF OBJECT_ID(N'[fhir].[Patient_Address]', 'U') IS NOT NULL
   AND COL_LENGTH('fhir.Patient_Address', 'parish_name') IS NULL
    ALTER TABLE [fhir].[Patient_Address] ADD [parish_name] NVARCHAR(60) NULL;
GO

IF OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
   AND COL_LENGTH('dim.Borger', 'statuskode') IS NULL
    ALTER TABLE [dim].[Borger] ADD [statuskode] NVARCHAR(2) NULL;
GO

IF OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
   AND COL_LENGTH('dim.Borger', 'statusdato') IS NULL
    ALTER TABLE [dim].[Borger] ADD [statusdato] DATE NULL;
GO

IF OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
   AND COL_LENGTH('dim.Borger', 'doedsdato') IS NULL
    ALTER TABLE [dim].[Borger] ADD [doedsdato] DATE NULL;
GO

IF OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
   AND COL_LENGTH('dim.Borger', 'juridisk_koensskifte_dato') IS NULL
    ALTER TABLE [dim].[Borger] ADD [juridisk_koensskifte_dato] DATE NULL;
GO

IF OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
   AND COL_LENGTH('dim.Borger', 'aegtefaelle_cpr_nummer') IS NULL
    ALTER TABLE [dim].[Borger] ADD [aegtefaelle_cpr_nummer] VARCHAR(10) NULL;
GO

-- The SELECT * view keeps stored column metadata and must follow the table at once.
IF OBJECT_ID(N'[vw_fhir].[Patient]', N'V') IS NOT NULL
    EXEC sys.sp_refreshview N'[vw_fhir].[Patient]';
GO

-- History rows marked Æ in 023 are no longer address periods. An Æ period without a valid
-- row on the same move-in date existed only through Æ, so the versions built from it are
-- retired here, in ref.Patient_Address_To_Borger and dim.Borger, before the rebuild. The
-- nightly MERGEs count only versions that go from live to retired, so they see none of these.
-- A row under an earlier personal number is matched through 022 to the current number.
IF OBJECT_ID(N'[arc].[cpr_023_historisk_adresse]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[arc].[cpr_022_historisk_personnummer]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[ref].[Patient_Address_To_Borger]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[dim].[Borger]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        DROP TABLE IF EXISTS #retired;
        WITH h AS (
            SELECT LTRIM(RTRIM(pnr)) AS pnr,
                   UPPER(ISNULL(LTRIM(RTRIM(annkor)), N'''')) AS annkor,
                   TRY_CONVERT(date, LEFT(LTRIM(RTRIM(tilflydto)), 8), 112) AS fra
            FROM [arc].[cpr_023_historisk_adresse]
            WHERE dw_is_deleted = 0
        ),
        twinless AS (
            SELECT DISTINCT ae.pnr, ae.fra
            FROM h AS ae
            WHERE ae.annkor = N''Æ'' AND ae.fra IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM h AS v
                  WHERE v.pnr = ae.pnr AND v.fra = ae.fra
                    AND v.annkor NOT IN (N''A'', N''K'', N''Æ'')
              )
        ),
        person AS (
            SELECT COALESCE(LTRIM(RTRIM(n.pnrgaeld)), t.pnr) AS cpr, t.fra
            FROM twinless AS t
            LEFT JOIN [arc].[cpr_022_historisk_personnummer] AS n
                ON LTRIM(RTRIM(n.pnr)) = t.pnr AND n.dw_is_deleted = 0
        )
        SELECT DISTINCT r.dw_sk_Borger
        INTO #retired
        FROM [ref].[Patient_Address_To_Borger] AS r
        JOIN person AS p
            ON p.cpr = r.cpr AND CAST(r.address_period_start AS date) = p.fra
        WHERE r.dw_is_deleted = 0 AND r.dw_is_current = 0;

        UPDATE r
        SET dw_is_deleted = 1, dw_is_current = 0,
            dw_valid_to = CAST(SYSUTCDATETIME() AS datetime2(0)),
            dw_timestamp_update = CAST(SYSUTCDATETIME() AS datetime2(0))
        FROM [ref].[Patient_Address_To_Borger] AS r
        JOIN #retired AS x ON x.dw_sk_Borger = r.dw_sk_Borger;
        PRINT CONCAT(@@ROWCOUNT, N'' Æ versions retired in ref.Patient_Address_To_Borger.'');

        UPDATE d
        SET dw_is_deleted = 1, dw_is_current = 0,
            dw_timestamp_update = CAST(SYSUTCDATETIME() AS datetime2(0))
        FROM [dim].[Borger] AS d
        JOIN #retired AS x ON x.dw_sk_Borger = d.dw_sk_Borger
        WHERE d.dw_is_deleted = 0;
        PRINT CONCAT(@@ROWCOUNT, N'' Æ versions retired in dim.Borger.'');

        DROP TABLE IF EXISTS #retired;';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NULL
    PRINT 'No meta.DFMState on this database (expected on DSO) - no checkpoint to reset.';
ELSE
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [schema_name] = ''arc''
                     AND [table_name] = ''ifdb_patient'')
        BEGIN
            EXEC [meta].[usp_dfm_reset] @schema_name = ''arc'', @table_name = ''ifdb_patient'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''New column JURIDISK_KOEN_SKIFTE_DATO: the next archive run reads the source table again.'',
                 @scope = ''staging'';
            PRINT ''arc / ifdb_patient checkpoint reset to 1900-01-01.'';
        END
        ELSE
            PRINT ''arc / ifdb_patient has not run on this database - its first run reads everything.'';';
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_resource''
                     AND [schema_name] = ''fhir_server'' AND [table_name] = ''Patient'')
        BEGIN
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir_server'', @table_name = ''Patient'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''New citizen fields: every person with an EPJ row is rebuilt with the EPJ and register contributions.'',
                 @scope = ''staging'';
            PRINT ''fhir_server / Patient checkpoint reset to 1900-01-01; the next ordinary run rebuilds every person.'';
        END
        ELSE
            PRINT ''fhir_server / Patient has not run on this database - its first run is a full load.'';';
GO
