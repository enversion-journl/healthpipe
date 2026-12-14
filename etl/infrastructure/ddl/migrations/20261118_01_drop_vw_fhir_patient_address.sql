-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Migration: drop vw_fhir.Patient_Address
--
-- fhir.Patient_Address is consumed only by ref.Patient_Address_To_Borger ->
-- dim.Borger and has no view for consumers. The view exposed the earlier,
-- soft-deleted address rows of a protected citizen with their period dates.
-- It is removed from views/fhir/01_vw_fhir.sql and is not recreated.
--
-- The view only exists on DSO. A drop of a view that is not there is a no-op,
-- and so is a re-run. Runs on staging and DSO.
IF OBJECT_ID(N'[vw_fhir].[Patient_Address]', 'V') IS NOT NULL
    DROP VIEW [vw_fhir].[Patient_Address];
GO
