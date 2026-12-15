-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Demo Clinic archive tables (staging database only).
-- arc mirrors the source columns 1:1 and adds the two DWH audit columns.

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'demo_clinic_clinic'
)
BEGIN
    CREATE TABLE [arc].[demo_clinic_clinic] (
        [clinic_code]         varchar(8)    NOT NULL,
        [clinic_name]         nvarchar(60)  NULL,
        [donor_chairs]        int           NULL,
        [is_active]           bit           NULL,
        [changed_at]          datetime2(0)  NOT NULL,
        [dw_timestamp_insert] DATETIME2(0)  NOT NULL CONSTRAINT [DF_demo_clinic_clinic_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update] DATETIME2(0)  NOT NULL,
        CONSTRAINT [PK_arc_demo_clinic_clinic] PRIMARY KEY CLUSTERED ([clinic_code])
    );
END
GO

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'demo_clinic_donation'
)
BEGIN
    CREATE TABLE [arc].[demo_clinic_donation] (
        [donation_id]         int           NOT NULL,
        [clinic_code]         varchar(8)    NULL,
        [donor_code]          varchar(8)    NULL,
        [donated_at]          datetime2(0)  NOT NULL,
        [volume_ml]           int           NULL,
        [changed_at]          datetime2(0)  NOT NULL,
        [dw_timestamp_insert] DATETIME2(0)  NOT NULL CONSTRAINT [DF_demo_clinic_donation_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update] DATETIME2(0)  NOT NULL,
        CONSTRAINT [PK_arc_demo_clinic_donation] PRIMARY KEY CLUSTERED ([donation_id])
    );
END
GO
