-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Reference tables: staging only
--
-- The `ref` schema bridges between FHIR-native string IDs (patient_id) and
-- the INT surrogate keys used by dim.Borger and downstream fact tables.
--
--   * ref.PatientToBorger            — entity-mapping (dw_ek_Borger ↔ patient_id)
--   * ref.Patient_Address_To_Borger  — version-mapping (dw_sk_Borger ↔ address
--                                      period), with non-overlapping dw_valid_from/
--                                      dw_valid_to derived from LEAD(address_period_start).
--   * ref.FakturaToPostering         — fct.Faktura ↔ fct.Postering bridge.
--   * ref.KMDFakturalinjeUNSPSCMatch — KMD → MySupply UNSPSC match keys.
--   * ref.FakturalinjeMatchKeys      — match keys per fakturalinje.
--   * ref.Organisation               — entity-mapping (dw_ek_Organisation ↔
--                                      organization_id), replaces map.Organisation.
--   * ref.PatientIdentity            — which identities belong to the same citizen.
--   * ref.BeskyttetPatientKommune    — municipality per address period for a
--                                      citizen with name and address protection.
--   * ref.CPRAdresseUUID             — street name and postcode per CPR address UUID,
--                                      from the current addresses.
--   * ref.CPRVejadresse              — street name and postcode per CPR road code
--                                      and house number, from the current addresses.
--
-- dso_infra_ref does not load this file; the ref tables DSO serves are in
-- 02_staging_and_dso.sql. See data_lineage/dim/dim_borger.yml notes for the
-- full architecture.
-- ============================================================================

-- ============================================================================
-- ref.PatientToBorger — entity-mapping
--
-- One row per patient. dw_ek_Borger is the INT IDENTITY surrogate used by
-- dim.Borger.dw_ek_Borger. patient_id is the FHIR resource id and is also
-- carried so downstream joins to fhir.* tables don't need a separate lookup.
--
-- Identifier columns (cpr, x_ecpr, d_ecpr) are denormalized copies of the
-- corresponding fhir.Patient identifier slices — at least one must be set
-- per patient (enforced by CHECK constraint). Soft-deleted rows
-- (dw_is_deleted = 1) are exempt from the constraint so cascade-deletes
-- from FHIR don't have to clear identifier values to drop the row.
--
-- PK is composite (dw_ek_Borger, patient_id) so the DW_EK-first lookup
-- pattern used by fact-table loaders works without an extra index.
-- ============================================================================
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[PatientToBorger]') AND type = 'U')
BEGIN
    CREATE TABLE [ref].[PatientToBorger] (
        [dw_ek_Borger] INT IDENTITY(1,1) NOT NULL,
        [patient_id] NVARCHAR(255) NOT NULL,
        [cpr] VARCHAR(10) NULL,
        [x_ecpr] NVARCHAR(50) NULL,
        [d_ecpr] NVARCHAR(50) NULL,
        [dw_is_deleted] BIT NOT NULL CONSTRAINT [DF_PatientToBorger_dw_is_deleted] DEFAULT 0,
        [dw_timestamp_insert] DATETIME2(0) NOT NULL CONSTRAINT [DF_PatientToBorger_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update] DATETIME2(0) NOT NULL CONSTRAINT [DF_PatientToBorger_dw_timestamp_update] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_PatientToBorger] PRIMARY KEY CLUSTERED ([dw_ek_Borger], [patient_id]),
        CONSTRAINT [UQ_Ref_PatientToBorger_PatientId] UNIQUE ([patient_id]),
        CONSTRAINT [CK_Ref_Patient_Borger_HasIdentifier] CHECK (
            [dw_is_deleted] = 1
            OR [cpr] IS NOT NULL
            OR [x_ecpr] IS NOT NULL
            OR [d_ecpr] IS NOT NULL
        )
    ) ON [PRIMARY];
END
GO

-- ============================================================================
-- ref.Patient_Address_To_Borger — version-mapping with non-overlap intervals
--
-- One row per (patient × address-period). dw_sk_Borger is the INT IDENTITY
-- surrogate that carries the T2 versioning of dim.Borger.
--
-- dw_valid_from / dw_valid_to are computed from address_period_start via
-- LEAD(): the next row's address_period_start becomes the previous row's
-- dw_valid_to (half-open interval [dw_valid_from, dw_valid_to)).
-- address_period_end does NOT drive dw_valid_to — this guarantees
-- non-overlapping intervals even when source data has overlapping
-- period_end values. See data_lineage/fhir/fhir_patient_address.yml.
--
-- Sentinels: first version per patient gets dw_valid_from = '1900-01-01';
-- last (current) version gets dw_valid_to = '9999-12-31 23:59:59'.
--
-- IFDB-only patients (no recorded address.period.start) get a row with
-- address_period_start = '1900-01-01' as a default; this row is replaced
-- by real periods when Datafordeleren delivers historik.
--
-- A citizen with name and address protection who has rows in
-- ref.BeskyttetPatientKommune gets one row per change of populationsansvar from
-- them instead, and the row carries that populationsansvar.
-- ============================================================================
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[Patient_Address_To_Borger]') AND type = 'U')
BEGIN
    CREATE TABLE [ref].[Patient_Address_To_Borger] (
        [dw_sk_Borger] INT IDENTITY(1,1) NOT NULL,
        [patient_id] NVARCHAR(255) NOT NULL,
        [cpr] VARCHAR(10) NULL,
        [x_ecpr] NVARCHAR(50) NULL,
        [d_ecpr] NVARCHAR(50) NULL,
        [address_period_start] DATETIME2(0) NOT NULL CONSTRAINT [DF_Patient_Address_To_Borger_address_period_start] DEFAULT '1900-01-01',
        [address_period_end] DATETIME2(0) NULL,
        [dw_valid_from] DATETIME2(0) NOT NULL,
        [dw_valid_to] DATETIME2(0) NOT NULL,
        [dw_is_current] BIT NOT NULL CONSTRAINT [DF_Patient_Address_To_Borger_dw_is_current] DEFAULT 1,
        [dw_is_deleted] BIT NOT NULL CONSTRAINT [DF_Patient_Address_To_Borger_dw_is_deleted] DEFAULT 0,
        -- Set only on the versions of a protected citizen, which carry no municipality.
        [populationsansvar] NVARCHAR(50) NULL,
        [dw_timestamp_insert] DATETIME2(0) NOT NULL CONSTRAINT [DF_Patient_Address_To_Borger_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update] DATETIME2(0) NOT NULL CONSTRAINT [DF_Patient_Address_To_Borger_dw_timestamp_update] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_Patient_Address_To_Borger] PRIMARY KEY CLUSTERED ([dw_sk_Borger], [patient_id]),
        CONSTRAINT [CK_Ref_Patient_Address_Borger_HasIdentifier] CHECK (
            [dw_is_deleted] = 1
            OR [cpr] IS NOT NULL
            OR [x_ecpr] IS NOT NULL
            OR [d_ecpr] IS NOT NULL
        ),
        CONSTRAINT [CK_Ref_Patient_Address_Borger_CurrentNotDeleted] CHECK (
            [dw_is_deleted] = 0 OR [dw_is_current] = 0
        )
    ) ON [PRIMARY];
END
GO

-- Temporal lookup index — matches IX_Dim_Borger_Temporal pattern so fact
-- loaders can resolve dw_sk_Borger via (patient_id, event_date >= dw_valid_from
-- AND event_date < dw_valid_to) without joining to dim.Borger.
IF NOT EXISTS (SELECT * FROM sys.indexes WHERE object_id = OBJECT_ID(N'[ref].[Patient_Address_To_Borger]') AND name = N'IX_Ref_Patient_Address_To_Borger_Temporal')
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Ref_Patient_Address_To_Borger_Temporal]
    ON [ref].[Patient_Address_To_Borger] (
        [patient_id] ASC,
        [dw_valid_from] ASC,
        [dw_valid_to] ASC
    )
    INCLUDE ([dw_sk_Borger])
    ON [PRIMARY];
END
GO

-- MERGE key uniqueness — required for MERGE on (patient_id, address_period_start).
IF NOT EXISTS (SELECT * FROM sys.indexes WHERE object_id = OBJECT_ID(N'[ref].[Patient_Address_To_Borger]') AND name = N'UX_Ref_Patient_Address_To_Borger_PatientPeriod')
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX [UX_Ref_Patient_Address_To_Borger_PatientPeriod]
    ON [ref].[Patient_Address_To_Borger] (
        [patient_id] ASC,
        [address_period_start] ASC
    )
    ON [PRIMARY];
END
GO

-- At most one current version per patient. Skip while duplicates remain;
-- re-run infra after a rebuild. Existing tables are patched by
-- 20260813_borger_one_current_version.sql.
IF OBJECT_ID(N'[ref].[Patient_Address_To_Borger]', 'U') IS NOT NULL
   AND NOT EXISTS (
       SELECT 1 FROM sys.indexes
       WHERE object_id = OBJECT_ID(N'[ref].[Patient_Address_To_Borger]')
         AND name = N'UX_Ref_Patient_Address_Borger_CurrentPatient'
   )
   AND NOT EXISTS (
       SELECT 1
       FROM [ref].[Patient_Address_To_Borger]
       WHERE [dw_is_current] = 1
       GROUP BY [patient_id]
       HAVING COUNT(*) > 1
   )
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX [UX_Ref_Patient_Address_Borger_CurrentPatient]
    ON [ref].[Patient_Address_To_Borger] ([patient_id] ASC)
    WHERE [dw_is_current] = 1
    ON [PRIMARY];
END
GO

-- ============================================================================
-- ref.FakturaToPostering — fct.Faktura ↔ fct.Postering bridge
--
-- Full crosswalk of matched (dw_ek_Faktura, dw_ek_Postering) pairs with
-- "newest" flags for bidirectional FK resolution. Matched on conformed
-- (dw_ek_Kreditor, faktura_nr). Soft-delete model (dw_is_deleted).
-- ============================================================================
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[FakturaToPostering]') AND type = 'U')
BEGIN
    CREATE TABLE [ref].[FakturaToPostering] (
        [dw_ek_Faktura] INT NOT NULL,
        [dw_ek_Postering] INT NOT NULL,
        [dw_ek_Kreditor] INT NOT NULL CONSTRAINT [DF_FakturaToPostering_dw_ek_Kreditor] DEFAULT -1,
        [faktura_nr] NVARCHAR(100) NULL,
        [is_newest_postering_for_faktura] BIT NOT NULL CONSTRAINT [DF_FakturaToPostering_is_newest_postering_for_faktura] DEFAULT 0,
        [is_newest_faktura_for_postering] BIT NOT NULL CONSTRAINT [DF_FakturaToPostering_is_newest_faktura_for_postering] DEFAULT 0,
        [dw_is_deleted] BIT NOT NULL CONSTRAINT [DF_FakturaToPostering_dw_is_deleted] DEFAULT 0,
        [dw_timestamp_insert] DATETIME2(0) NOT NULL CONSTRAINT [DF_FakturaToPostering_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update] DATETIME2(0) NOT NULL CONSTRAINT [DF_FakturaToPostering_dw_timestamp_update] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_FakturaToPostering] PRIMARY KEY CLUSTERED ([dw_ek_Faktura] ASC, [dw_ek_Postering] ASC)
    ) ON [PRIMARY];
END
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[ref].[FakturaToPostering]') AND name = 'IX_Ref_FakturaToPostering_Postering')
   AND EXISTS (SELECT 1 FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[FakturaToPostering]') AND type = 'U')
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Ref_FakturaToPostering_Postering]
    ON [ref].[FakturaToPostering] ([dw_ek_Postering] ASC) ON [PRIMARY];
END
GO

-- ============================================================================
-- ref.KMDFakturalinjeUNSPSCMatch — KMD → MySupply UNSPSC tiered lookup
--
-- Pre-computed match keys for fct.Fakturalinje UNSPSC apply-pass. Soft-delete
-- model (dw_is_deleted). Populated by ref_kmd_fakturalinje_unspsc_match.
-- ============================================================================
IF NOT EXISTS (
    SELECT * FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[KMDFakturalinjeUNSPSCMatch]') AND type = 'U'
)
BEGIN
    CREATE TABLE [ref].[KMDFakturalinjeUNSPSCMatch] (
        [dw_sk_KMDFakturalinjeUNSPSCMatch] INT IDENTITY(1, 1) NOT NULL,
        [clean_code_kreditor] NVARCHAR(200)  NOT NULL,
        [clean_code_faktura]  NVARCHAR(500)  NOT NULL,
        [match_tier]          TINYINT        NOT NULL,
        [line_amount_sum]     DECIMAL(18, 4) NULL,
        [invoiced_quantity]   DECIMAL(18, 4) NULL,
        [unit_price]          DECIMAL(18, 4) NULL,
        [invoice_total]       DECIMAL(18, 4) NULL,
        [dw_ek_UNSPSC]       INT            NOT NULL,
        [dw_is_deleted]       BIT            NOT NULL
            CONSTRAINT [DF_KMDFakturalinjeUNSPSCMatch_dw_is_deleted] DEFAULT 0,
        [dw_timestamp_insert] DATETIME2(0) NOT NULL
            CONSTRAINT [DF_KMDFakturalinjeUNSPSCMatch_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update] DATETIME2(0) NOT NULL CONSTRAINT [DF_KMDFakturalinjeUNSPSCMatch_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Ref_KmdFakturalinjeUnspscMatch]
            PRIMARY KEY CLUSTERED ([dw_sk_KMDFakturalinjeUNSPSCMatch] ASC)
    ) ON [PRIMARY];
END
GO
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[ref].[KMDFakturalinjeUNSPSCMatch]')
      AND name = 'UX_ref_KMDFakturalinjeUNSPSCMatch_keys'
)
   AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[KMDFakturalinjeUNSPSCMatch]') AND type = 'U'
)
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX [UX_ref_KMDFakturalinjeUNSPSCMatch_keys]
        ON [ref].[KMDFakturalinjeUNSPSCMatch] (
            [clean_code_kreditor],
            [match_tier],
            [clean_code_faktura],
            [line_amount_sum],
            [invoiced_quantity],
            [unit_price],
            [invoice_total]
        )
        WHERE [dw_is_deleted] = 0;
END
GO
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[ref].[KMDFakturalinjeUNSPSCMatch]')
      AND name = 'IX_ref_KMDFakturalinjeUNSPSCMatch_lookup'
)
   AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[KMDFakturalinjeUNSPSCMatch]') AND type = 'U'
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_ref_KMDFakturalinjeUNSPSCMatch_lookup]
        ON [ref].[KMDFakturalinjeUNSPSCMatch] (
            [match_tier],
            [clean_code_kreditor],
            [clean_code_faktura],
            [line_amount_sum],
            [invoiced_quantity],
            [unit_price],
            [invoice_total]
        )
        WHERE [dw_is_deleted] = 0;
END
GO
-- Delta-indeks for fct_apply_fakturalinje_unspsc's #RefChangedKeys-udtræk.
-- BEVIDST UFILTRERET: apply-passet skal se soft-deletede rækker, for det er dem
-- der får en linje til at falde tilbage til -1 (der er ikke længere et separat
-- demote-pass). Et `WHERE dw_is_deleted = 0`-filter kan derfor ikke bruges af den
-- forespørgsel, og med kun filtrerede indeks på tabellen faldt planen tilbage på
-- en fuld clustered scan ved hver kørsel.
-- De to clean_code-kolonner ligger i INCLUDE, ikke i nøglen: forespørgslen
-- projicerer dem kun, og NVARCHAR(200)+NVARCHAR(500) ville lægge 1400 bytes i en
-- nøgle med en grænse på 1700.
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[ref].[KMDFakturalinjeUNSPSCMatch]')
      AND name = 'IX_ref_KMDFakturalinjeUNSPSCMatch_delta'
)
   AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[KMDFakturalinjeUNSPSCMatch]') AND type = 'U'
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_ref_KMDFakturalinjeUNSPSCMatch_delta]
        ON [ref].[KMDFakturalinjeUNSPSCMatch] ([dw_timestamp_update])
        INCLUDE ([clean_code_kreditor], [clean_code_faktura]);
END
GO

-- ============================================================================
-- ref.FakturalinjeMatchKeys — komplet match-nøgle-tabel pr. fakturalinje
--
-- Persisterer de nøgler fct_apply_fakturalinje_unspsc skal bruge for ALLE
-- fakturalinjer (grain dw_ek_Fakturalinje, delt PK med fct.Fakturalinje).
-- Gør apply uafhængig af delta-staging, så sent-ankommet KMD-ref kan berige
-- gamle linjer. Vedligeholdes af ref_fakturalinje_matchkeys.
-- ============================================================================
IF NOT EXISTS (
    SELECT * FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[FakturalinjeMatchKeys]') AND type = 'U'
)
BEGIN
    CREATE TABLE [ref].[FakturalinjeMatchKeys] (
        [dw_ek_Fakturalinje]         INT            NOT NULL,
        [clean_code_Kreditor]        NVARCHAR(200)  NULL,
        [clean_code_Kreditor_header] NVARCHAR(200)  NULL,
        [clean_code_Faktura]         NVARCHAR(500)  NULL,
        [linje_beloeb]               DECIMAL(18, 4) NULL,
        [enheds_pris]                DECIMAL(18, 4) NULL,
        [antal_enheder_faktureret]   DECIMAL(18, 4) NULL,
        [faktura_total]              DECIMAL(18, 4) NULL,
        [dw_ek_Dato_faktura]         INT            NOT NULL
            CONSTRAINT [DF_FakturalinjeMatchKeys_dw_ek_Dato_faktura] DEFAULT -1,
        [dw_timestamp_insert] DATETIME2(0) NOT NULL
            CONSTRAINT [DF_FakturalinjeMatchKeys_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update] DATETIME2(0) NOT NULL CONSTRAINT [DF_FakturalinjeMatchKeys_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Ref_FakturalinjeMatchKeys]
            PRIMARY KEY CLUSTERED ([dw_ek_Fakturalinje] ASC)
    ) ON [PRIMARY];
END
GO
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[ref].[FakturalinjeMatchKeys]')
      AND name = 'IX_ref_fakturalinje_matchkeys_primary'
)
   AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[FakturalinjeMatchKeys]') AND type = 'U'
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_ref_fakturalinje_matchkeys_primary]
        ON [ref].[FakturalinjeMatchKeys] ([clean_code_Kreditor], [clean_code_Faktura])
        INCLUDE ([linje_beloeb], [enheds_pris], [antal_enheder_faktureret], [faktura_total]);
END
GO
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[ref].[FakturalinjeMatchKeys]')
      AND name = 'IX_ref_fakturalinje_matchkeys_header'
)
   AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[FakturalinjeMatchKeys]') AND type = 'U'
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_ref_fakturalinje_matchkeys_header]
        ON [ref].[FakturalinjeMatchKeys] ([clean_code_Kreditor_header], [clean_code_Faktura])
        INCLUDE ([linje_beloeb], [enheds_pris], [antal_enheder_faktureret], [faktura_total]);
END
GO
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[ref].[FakturalinjeMatchKeys]')
      AND name = 'IX_ref_fakturalinje_matchkeys_timestamp'
)
   AND EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[ref].[FakturalinjeMatchKeys]') AND type = 'U'
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_ref_fakturalinje_matchkeys_timestamp]
        ON [ref].[FakturalinjeMatchKeys] ([dw_timestamp_update])
        INCLUDE ([dw_ek_Dato_faktura]);
END
GO

-- ============================================================================
-- ref.Organisation — entity-mapping (dw_ek_Organisation ↔ organization_id)
--
-- One row per SOR organisation. dw_ek_Organisation is the INT IDENTITY
-- surrogate consumed by dim.Organisation.dw_ek_Organisation and every fact /
-- dim that FKs to it (dim.Lager, dim.Rekvirent, ...).
-- organization_id is the fhir.Organization resource id and is carried so
-- downstream joins to fhir.* don't need a separate lookup.
--
-- sor_code is a denormalized copy of the fhir.Organization SOR identifier
-- slice (identifier_value_sor) — it is the SOR business key and must be set
-- on every live row (enforced by CHECK). Soft-deleted rows (dw_is_deleted = 1)
-- are exempt so an org leaving SOR can be dropped without clearing sor_code,
-- preserving the DW_EK for historical fact FKs.
--
-- This table REPLACES map.Organisation as the source of dw_ek_Organisation.
-- Existing keys are migrated 1:1 (IDENTITY_INSERT) by the seeding migration
-- 20260618_ref_organisation.sql so downstream FKs stay valid.
--
-- PK is composite (dw_ek_Organisation, organization_id) so the DW_EK-first
-- lookup used by fact-table loaders works without an extra index. There is no
-- temporal lookup TVF — dim.Organisation is Type 1 (one current row per org).
-- ============================================================================
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[Organisation]') AND type = 'U')
BEGIN
    CREATE TABLE [ref].[Organisation] (
        [dw_ek_Organisation] INT IDENTITY(1,1) NOT NULL,
        [organization_id] NVARCHAR(255) NOT NULL,
        [sor_code] VARCHAR(50) NULL,
        [dw_is_deleted] BIT NOT NULL CONSTRAINT [DF_Organisation_dw_is_deleted] DEFAULT 0,
        [dw_timestamp_insert] DATETIME2(0) NOT NULL CONSTRAINT [DF_Organisation_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update] DATETIME2(0) NOT NULL CONSTRAINT [DF_Organisation_dw_timestamp_update] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_Organisation] PRIMARY KEY CLUSTERED ([dw_ek_Organisation], [organization_id]),
        CONSTRAINT [UQ_Ref_Organisation_OrganizationId] UNIQUE ([organization_id]),
        CONSTRAINT [CK_Ref_Organisation_HasIdentifier] CHECK (
            [dw_is_deleted] = 1
            OR [sor_code] IS NOT NULL
        )
    ) ON [PRIMARY];
END
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[ref].[Organisation]') AND name = 'IX_Ref_Organisation_SorCode')
   AND EXISTS (SELECT 1 FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[Organisation]') AND type = 'U')
BEGIN
    CREATE NONCLUSTERED INDEX [IX_Ref_Organisation_SorCode]
    ON [ref].[Organisation] ([sor_code] ASC) ON [PRIMARY];
END
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'[ref].[Organisation]') AND name = 'UQ_Ref_Organisation_SorCode_Live')
   AND EXISTS (SELECT 1 FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[Organisation]') AND type = 'U')
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX [UQ_Ref_Organisation_SorCode_Live]
    ON [ref].[Organisation] ([sor_code])
    WHERE [dw_is_deleted] = 0 AND [sor_code] IS NOT NULL;
END
GO

-- ============================================================================
-- ref.PatientIdentity — which identities belong to the same citizen
--
-- One row per identity (a CPR or an EPJ patient id) and the person it belongs
-- to, keyed by the current CPR, or the EPJ id for a person without one. Built by
-- ref_patient_identity from EPJ's archive rows and CPR record 022; identities
-- only, no demographics.
-- ============================================================================

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'ref' AND TABLE_NAME = 'PatientIdentity'
)
BEGIN
    CREATE TABLE [ref].[PatientIdentity] (
        [identity_system]      NVARCHAR(128) NOT NULL,
        [identity_value]       NVARCHAR(64)  NOT NULL,
        -- The current CPR, or 'epj:<patient-id>' for a person without one.
        [person_key]           NVARCHAR(70)  NOT NULL,
        -- 1 for the current CPR and the primary patient id; 0 otherwise.
        [is_current]           BIT           NOT NULL,
        -- 'epj' (archive row) or 'cpr_022'.
        [source]               NVARCHAR(16)  NOT NULL,
        [dw_timestamp_insert]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_PatientIdentity_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_PatientIdentity_dw_timestamp_update] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_PatientIdentity] PRIMARY KEY CLUSTERED ([identity_system], [identity_value])
    ) ON [PRIMARY];
    -- Lookups run both ways: identity to person and person to identities.
    CREATE NONCLUSTERED INDEX [IX_Ref_PatientIdentity_person]
        ON [ref].[PatientIdentity] ([person_key])
        INCLUDE ([identity_system], [identity_value], [is_current]);
END
GO

-- ============================================================================
-- ref.BeskyttetPatientKommune — municipality per address period, protected only
--
-- One row per address period of a citizen with name and address protection,
-- with the period's municipality code. The Patient write point fills it from
-- the addresses the Patient builder replaces with the standard text, so the
-- municipality is on neither the FHIR server nor fhir.*. A written citizen
-- without protection has no rows. ref_patient_address_borger reads it to give
-- a protected citizen one version per change of populationsansvar.
-- Staging only; never synced.
-- ============================================================================
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[BeskyttetPatientKommune]') AND type = 'U')
BEGIN
    CREATE TABLE [ref].[BeskyttetPatientKommune] (
        [patient_id]           NVARCHAR(255) NOT NULL,
        [periode_start]        DATETIME2(0)  NOT NULL,
        [kommunekode]          NVARCHAR(8)   NULL,
        [dw_timestamp_insert]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_BeskyttetPatientKommune_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_BeskyttetPatientKommune_dw_timestamp_update] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_BeskyttetPatientKommune] PRIMARY KEY CLUSTERED ([patient_id], [periode_start])
    ) ON [PRIMARY];
END
GO

-- ============================================================================
-- ref.CPRAdresseUUID — street name and postcode for CPR's address UUIDs
--
-- CPR's historical addresses (record 023) carry the address UUID but no street
-- name or postcode. The current addresses of all persons (002, 003) carry both,
-- and this table collects them per UUID; street and postcode are left empty when
-- the residents of the address do not agree on one. Rows are added and corrected,
-- never removed. Staging only; never synced.
-- ============================================================================
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[CPRAdresseUUID]') AND type = 'U')
BEGIN
    CREATE TABLE [ref].[CPRAdresseUUID] (
        -- Lower case, as the register contribution looks it up.
        [adresse_uuid]         NVARCHAR(36)  NOT NULL,
        [vejnavn]              NVARCHAR(40)  NULL,
        [postnr]               NVARCHAR(4)   NULL,
        [postdistrikt]         NVARCHAR(20)  NULL,
        [dw_timestamp_insert]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_CPRAdresseUUID_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_CPRAdresseUUID_dw_timestamp_update] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_CPRAdresseUUID] PRIMARY KEY CLUSTERED ([adresse_uuid])
    ) ON [PRIMARY];
END
GO

-- ============================================================================
-- ref.CPRVejadresse — street name and postcode for CPR's road codes
--
-- CPR's historical addresses (record 023) carry municipality, road code and house
-- number but no street name or postcode. The current addresses of all persons
-- (002, 003) carry both, and this table collects them: one row per road
-- (husnummer = '') with the street name, and one row per house number with its
-- postcode. A road with more than one postcode has no postcode on the road row.
-- Rows are added and corrected, never removed, so a road keeps its name after
-- its last resident has moved. The register contribution uses it only for a
-- historical address whose UUID gives no street. Staging only; never synced.
-- ============================================================================
IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[ref].[CPRVejadresse]') AND type = 'U')
BEGIN
    CREATE TABLE [ref].[CPRVejadresse] (
        -- kommunekode (4) + vejkode (4) + husnummer (up to 4; empty on the road row).
        [noegle]               NVARCHAR(12)  NOT NULL,
        [kommunekode]          NVARCHAR(4)   NOT NULL,
        [vejkode]              NVARCHAR(4)   NOT NULL,
        [husnummer]            NVARCHAR(4)   NOT NULL,
        [vejnavn]              NVARCHAR(40)  NULL,
        [postnr]               NVARCHAR(4)   NULL,
        [postdistrikt]         NVARCHAR(20)  NULL,
        [dw_timestamp_insert]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_CPRVejadresse_dw_timestamp_insert] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        [dw_timestamp_update]  DATETIME2(0)  NOT NULL CONSTRAINT [DF_CPRVejadresse_dw_timestamp_update] DEFAULT CAST(SYSUTCDATETIME() AS datetime2(0)),
        CONSTRAINT [PK_Ref_CPRVejadresse] PRIMARY KEY CLUSTERED ([noegle])
    ) ON [PRIMARY];
END
GO
