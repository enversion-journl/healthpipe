-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Reset the fhir_server / ServiceRequest checkpoint so the ordinary run reposts every referral
-- and RIS order with what the current builder sets on them.
--
-- fhir_server_service_request_dfm posts three kinds of resources under this one checkpoint:
-- referrals and RIS orders (ServiceRequest) from arc.ifdb_henvisning and arc.ifdb_ris_ydelse,
-- and the RIS referral diagnoses (Condition) built from the same RIS rows. Resources posted
-- before the builder changed lack fields it sets today:
--
--   * referrals: authoredOn (HENVISNINGSDATO);
--   * RIS orders: the reasonReference to their RIS diagnosis, and the requester resolved from
--     the rekvirent SHAK code through conceptmap.SHAKToSOR;
--   * RIS diagnoses: the episode-of-care extension.
--
-- The builder only reposts a row that changed after the checkpoint, so resources nobody
-- touches would keep the old shape. With the checkpoint at 1900-01-01, the next
-- ifdb_dfm_daily_job run reposts every referral and RIS row. The SQL-on-FHIR and DSO steps
-- then pick up the changed resources from the FHIR server's timestamps; nothing else is reset.
--
-- Runs against both databases. Both have meta.DFMState, but the fhir_server checkpoints live
-- in staging only, so the reset is fenced on the ServiceRequest checkpoint existing; it is a
-- no-op on DSO and on a staging database where the builder has not run, whose first run is a
-- full load. The file fails if meta.DFMState exists without meta.usp_dfm_reset. A rerun
-- resets the checkpoint again.

SET NOCOUNT ON;
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NOT NULL
   AND OBJECT_ID(N'[meta].[usp_dfm_reset]', 'P') IS NULL
    THROW 50014,
        N'meta.DFMState exists but meta.usp_dfm_reset does not - materialise staging_infra_dfm before this migration. Without the reset, referrals and RIS orders that do not change keep their old shape.',
        1;
GO

IF OBJECT_ID(N'[meta].[DFMState]', 'U') IS NULL
    PRINT 'No meta.DFMState on this database - no checkpoint to reset.';
ELSE
    EXEC sp_executesql N'
        IF EXISTS (SELECT 1 FROM [meta].[DFMState]
                   WHERE [scope] = ''staging'' AND [target_type] = ''fhir_resource''
                     AND [schema_name] = ''fhir_server'' AND [table_name] = ''ServiceRequest'')
        BEGIN
            EXEC [meta].[usp_dfm_reset] @schema_name = ''fhir_server'', @table_name = ''ServiceRequest'',
                 @new_value = ''1900-01-01 00:00:00'',
                 @reason = N''Referral authoredOn, RIS order reasonReference and requester, and RIS diagnosis episode of care: every referral and RIS row is reposted by the ordinary delta.'',
                 @scope = ''staging'';
            PRINT ''ServiceRequest checkpoint reset to 1900-01-01; the next ordinary run reposts every referral and RIS row.'';
        END
        ELSE
            PRINT ''No fhir_server/ServiceRequest checkpoint on this database - nothing to reset.'';';
GO
