-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261105_04_dso_drop_staging_only_ref_tables
--
-- Drops the ref tables that nothing fills or reads on DSO:
--   * ref.PatientToBorger, ref.Patient_Address_To_Borger, ref.PatientIdentity
--   * ref.Organisation
--   * ref.FakturaToPostering, ref.KMDFakturalinjeUNSPSCMatch,
--     ref.FakturalinjeMatchKeys
-- They build dim.Borger, dim.Organisation, the HAIBA datamart, the FHIR patient
-- identities and the ERP facts on staging; DSO receives the results through its
-- own syncs. The IDENTITY columns in ref.PatientToBorger,
-- ref.Patient_Address_To_Borger and ref.Organisation would issue DSO-local keys
-- that do not match the dims.
-- dso_infra_ref loads only tables/ref/02_staging_and_dso.sql, so the tables are not
-- created again.
--
-- Only a database whose name starts with DSO_Basismodel, in any case, runs the
-- drops. Staging keeps the tables, and so does any other database.
-- Each table that is already absent is skipped. Stops with an error, without
-- dropping anything, when another object in the DSO database still references
-- one of the tables: a view that is not schemabound would otherwise only fail
-- when it is queried.
-- ============================================================================

IF LOWER(DB_NAME()) LIKE N'dso_basismodel%'
BEGIN
    DECLARE @tables TABLE (
        [object_id] INT NOT NULL PRIMARY KEY,
        [name]      NVARCHAR(300) NOT NULL
    );

    INSERT INTO @tables ([object_id], [name])
    SELECT OBJECT_ID(t.[name], 'U'), t.[name]
    FROM (VALUES
        (N'[ref].[PatientToBorger]'),
        (N'[ref].[Patient_Address_To_Borger]'),
        (N'[ref].[PatientIdentity]'),
        (N'[ref].[Organisation]'),
        (N'[ref].[FakturaToPostering]'),
        (N'[ref].[KMDFakturalinjeUNSPSCMatch]'),
        (N'[ref].[FakturalinjeMatchKeys]')
    ) AS t ([name])
    WHERE OBJECT_ID(t.[name], 'U') IS NOT NULL;

    DECLARE @referencing NVARCHAR(MAX);

    SELECT @referencing = STRING_AGG(CAST(r.[reference] AS NVARCHAR(MAX)), N', ')
    FROM (
        SELECT DISTINCT
            QUOTENAME(OBJECT_SCHEMA_NAME(d.[referencing_id])) + N'.'
            + QUOTENAME(OBJECT_NAME(d.[referencing_id])) + N' -> ' + t.[name] AS [reference]
        FROM sys.sql_expression_dependencies AS d
        INNER JOIN @tables AS t ON t.[object_id] = d.[referenced_id]
        INNER JOIN sys.objects AS o ON o.[object_id] = d.[referencing_id]
        WHERE o.[object_id] NOT IN (SELECT [object_id] FROM @tables)
          AND o.[parent_object_id] NOT IN (SELECT [object_id] FROM @tables)
    ) AS r;

    IF @referencing IS NOT NULL
    BEGIN
        DECLARE @message NVARCHAR(2048) =
            N'Staging-only ref tables are still referenced on DSO: ' + LEFT(@referencing, 1900);
        THROW 50000, @message, 1;
    END

    DROP TABLE IF EXISTS [ref].[PatientToBorger];
    DROP TABLE IF EXISTS [ref].[Patient_Address_To_Borger];
    DROP TABLE IF EXISTS [ref].[PatientIdentity];
    DROP TABLE IF EXISTS [ref].[Organisation];
    DROP TABLE IF EXISTS [ref].[FakturaToPostering];
    DROP TABLE IF EXISTS [ref].[KMDFakturalinjeUNSPSCMatch];
    DROP TABLE IF EXISTS [ref].[FakturalinjeMatchKeys];
END
GO
