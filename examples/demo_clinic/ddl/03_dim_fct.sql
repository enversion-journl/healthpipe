-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Demo Clinic dimension and fact (staging and DSO databases).
-- The DSO sync copies the rows from staging, so both databases have the same columns.

IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[dim].[DemoClinic]') AND type = 'U'
)
BEGIN
    CREATE TABLE [dim].[DemoClinic] (
        [dw_ek_DemoClinic]      INT           NOT NULL,
        [clean_code_DemoClinic] NVARCHAR(100) NOT NULL,
        [clinic_code]           NVARCHAR(8)   NULL,
        [clinic_name]           NVARCHAR(60)  NULL,
        [donor_chairs]          INT           NULL,
        [active]                BIT           NULL,
        [dw_timestamp_insert]   DATETIME2(0)  NOT NULL CONSTRAINT [DF_DemoClinic_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]   DATETIME2(0)  NOT NULL CONSTRAINT [DF_DemoClinic_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Dim_DemoClinic] PRIMARY KEY CLUSTERED ([dw_ek_DemoClinic])
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM [dim].[DemoClinic] WHERE [dw_ek_DemoClinic] = -1)
BEGIN
    INSERT INTO [dim].[DemoClinic] ([dw_ek_DemoClinic], [clean_code_DemoClinic], [clinic_name])
    VALUES (-1, N'UNKNOWN', N'Unknown');
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[fct].[DemoDonation]') AND type = 'U'
)
BEGIN
    CREATE TABLE [fct].[DemoDonation] (
        [dw_ek_DemoDonation]     INT           NOT NULL,
        [dw_ek_DemoClinic]       INT           NOT NULL CONSTRAINT [DF_DemoDonation_dw_ek_DemoClinic] DEFAULT -1,
        [bk_donation_id]         INT           NOT NULL,
        [donor_code]             NVARCHAR(8)   NULL,
        [volume_ml]              INT           NULL,
        [dw_haendelsestidspunkt] DATETIME2(0)  NOT NULL,
        [dw_timestamp_insert]    DATETIME2(0)  NOT NULL CONSTRAINT [DF_DemoDonation_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]    DATETIME2(0)  NOT NULL CONSTRAINT [DF_DemoDonation_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Fct_DemoDonation] PRIMARY KEY CLUSTERED ([dw_ek_DemoDonation])
    );
END
GO
