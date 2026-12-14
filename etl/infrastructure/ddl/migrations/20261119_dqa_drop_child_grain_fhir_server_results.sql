-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- 20261119_dqa_drop_child_grain_fhir_server_results
--
-- Deletes the stored results of fhir_server_reconciliation for the five
-- child-grain FHIR tables that no longer carry that check; their stale rows are
-- now reported by sof_view_reconciliation.
--
-- dqa.v_latest and dqa_summary take the newest row per (subject, check_type,
-- name_suffix). Nothing writes these keys again, so their last result would stay
-- a current result forever, a failed one included.
--
-- Idempotent: a rerun finds no rows. The dqa tables exist only on staging; the
-- OBJECT_ID gate makes the file a no-op on DSO.
-- ============================================================================

IF OBJECT_ID(N'[dqa].[Results]', 'U') IS NOT NULL
BEGIN
    DELETE FROM [dqa].[Results]
    WHERE [check_type] = N'fhir_server_reconciliation'
      AND [subject] IN (
          N'fhir.Encounter_Location',
          N'fhir.Encounter_BedSpace',
          N'fhir.Encounter_Absence',
          N'fhir.Patient_Address',
          N'fhir.CarePlan_Activity'
      );
END
GO
