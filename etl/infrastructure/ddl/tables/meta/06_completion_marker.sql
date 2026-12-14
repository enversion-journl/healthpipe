-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ============================================================================
-- Completion markers
-- Written by sensors/completion_marker_sensor.py
--
--   meta.CompletionMarker — one row per marker: when the job behind it last
--                           succeeded. Read by systems outside this Dagster
--                           instance (the datamart code location, over a
--                           linked server) to start their own load after ours.
--
-- marker_name is the contract with the reader and stays fixed when the job
-- that sets it is replaced. The reader starts one load per new dagster_run_id.
-- completed_at_utc is that run's end time in UTC, also when the sensor writes
-- it late, and job_name is the job that set it.
--
-- dso_infra_meta runs every file in this folder, so the table exists on DSO
-- too; only the staging copy is written.
-- ============================================================================

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'meta' AND TABLE_NAME = 'CompletionMarker'
)
BEGIN
    CREATE TABLE [meta].[CompletionMarker] (
        [marker_name]       NVARCHAR(128)  NOT NULL,
        [completed_at_utc]  DATETIME2(3)   NOT NULL,
        [job_name]          NVARCHAR(256)  NOT NULL,
        [dagster_run_id]    NVARCHAR(128)  NOT NULL,
        CONSTRAINT [PK_CompletionMarker]
            PRIMARY KEY CLUSTERED ([marker_name])
    );
END
GO
