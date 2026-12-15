-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Demo Clinic map tables (staging database only).
-- A map table gives each CleanCode a stable entity key (dw_ek). -1 is the unknown member.

IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[map].[DemoClinic]') AND type = 'U'
)
BEGIN
    CREATE TABLE [map].[DemoClinic] (
        [dw_ek_DemoClinic]      INT IDENTITY(1, 1) NOT NULL,
        [clean_code_DemoClinic] NVARCHAR(100)      NOT NULL,
        [dw_timestamp_insert]   DATETIME2(0)       NOT NULL CONSTRAINT [DF_map_DemoClinic_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]   DATETIME2(0)       NOT NULL CONSTRAINT [DF_map_DemoClinic_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Map_DemoClinic] PRIMARY KEY CLUSTERED ([clean_code_DemoClinic])
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM [map].[DemoClinic] WHERE [dw_ek_DemoClinic] = -1)
BEGIN
    SET IDENTITY_INSERT [map].[DemoClinic] ON;
    INSERT INTO [map].[DemoClinic] ([dw_ek_DemoClinic], [clean_code_DemoClinic])
    VALUES (-1, N'UNKNOWN');
    SET IDENTITY_INSERT [map].[DemoClinic] OFF;
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[map].[DemoDonation]') AND type = 'U'
)
BEGIN
    CREATE TABLE [map].[DemoDonation] (
        [dw_ek_DemoDonation]      INT IDENTITY(1, 1) NOT NULL,
        [clean_code_DemoDonation] NVARCHAR(100)      NOT NULL,
        [dw_timestamp_insert]     DATETIME2(0)       NOT NULL CONSTRAINT [DF_map_DemoDonation_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]     DATETIME2(0)       NOT NULL CONSTRAINT [DF_map_DemoDonation_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Map_DemoDonation] PRIMARY KEY CLUSTERED ([clean_code_DemoDonation])
    );
END
GO
