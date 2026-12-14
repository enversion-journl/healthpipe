-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Demo Weather map tables (staging database only).
-- A map table gives each CleanCode a stable entity key (dw_ek). -1 is the unknown member.

IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[map].[DemoStation]') AND type = 'U'
)
BEGIN
    CREATE TABLE [map].[DemoStation] (
        [dw_ek_DemoStation]      INT IDENTITY(1, 1) NOT NULL,
        [clean_code_DemoStation] NVARCHAR(100)      NOT NULL,
        [dw_timestamp_insert]    DATETIME2(0)       NOT NULL CONSTRAINT [DF_map_DemoStation_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]    DATETIME2(0)       NOT NULL CONSTRAINT [DF_map_DemoStation_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Map_DemoStation] PRIMARY KEY CLUSTERED ([clean_code_DemoStation])
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM [map].[DemoStation] WHERE [dw_ek_DemoStation] = -1)
BEGIN
    SET IDENTITY_INSERT [map].[DemoStation] ON;
    INSERT INTO [map].[DemoStation] ([dw_ek_DemoStation], [clean_code_DemoStation])
    VALUES (-1, N'UNKNOWN');
    SET IDENTITY_INSERT [map].[DemoStation] OFF;
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[map].[DemoReading]') AND type = 'U'
)
BEGIN
    CREATE TABLE [map].[DemoReading] (
        [dw_ek_DemoReading]      INT IDENTITY(1, 1) NOT NULL,
        [clean_code_DemoReading] NVARCHAR(100)      NOT NULL,
        [dw_timestamp_insert]    DATETIME2(0)       NOT NULL CONSTRAINT [DF_map_DemoReading_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]    DATETIME2(0)       NOT NULL CONSTRAINT [DF_map_DemoReading_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Map_DemoReading] PRIMARY KEY CLUSTERED ([clean_code_DemoReading])
    );
END
GO
