-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Demo Weather dimension and fact (staging and DSO databases).
-- The DSO sync copies the rows from staging, so both databases have the same columns.

IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[dim].[DemoStation]') AND type = 'U'
)
BEGIN
    CREATE TABLE [dim].[DemoStation] (
        [dw_ek_DemoStation]      INT           NOT NULL,
        [clean_code_DemoStation] NVARCHAR(100) NOT NULL,
        [station_code]           NVARCHAR(8)   NULL,
        [station_name]           NVARCHAR(60)  NULL,
        [elevation_m]            INT           NULL,
        [active]                 BIT           NULL,
        [dw_timestamp_insert]    DATETIME2(0)  NOT NULL CONSTRAINT [DF_DemoStation_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]    DATETIME2(0)  NOT NULL CONSTRAINT [DF_DemoStation_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Dim_DemoStation] PRIMARY KEY CLUSTERED ([dw_ek_DemoStation])
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM [dim].[DemoStation] WHERE [dw_ek_DemoStation] = -1)
BEGIN
    INSERT INTO [dim].[DemoStation] ([dw_ek_DemoStation], [clean_code_DemoStation], [station_name])
    VALUES (-1, N'UNKNOWN', N'Unknown');
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[fct].[DemoReading]') AND type = 'U'
)
BEGIN
    CREATE TABLE [fct].[DemoReading] (
        [dw_ek_DemoReading]      INT           NOT NULL,
        [dw_ek_DemoStation]      INT           NOT NULL CONSTRAINT [DF_DemoReading_dw_ek_DemoStation] DEFAULT -1,
        [bk_reading_id]          INT           NOT NULL,
        [temperature_c]          DECIMAL(5,1)  NULL,
        [rainfall_mm]            DECIMAL(6,1)  NULL,
        [dw_haendelsestidspunkt] DATETIME2(0)  NOT NULL,
        [dw_timestamp_insert]    DATETIME2(0)  NOT NULL CONSTRAINT [DF_DemoReading_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]    DATETIME2(0)  NOT NULL CONSTRAINT [DF_DemoReading_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),
        CONSTRAINT [PK_Fct_DemoReading] PRIMARY KEY CLUSTERED ([dw_ek_DemoReading])
    );
END
GO
