-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Demo Weather archive tables (staging database only).
-- arc mirrors the source columns 1:1 and adds the two DWH audit columns.

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'demo_weather_station'
)
BEGIN
    CREATE TABLE [arc].[demo_weather_station] (
        [station_code]        varchar(8)    NOT NULL,
        [station_name]        nvarchar(60)  NULL,
        [elevation_m]         int           NULL,
        [is_active]           bit           NULL,
        [changed_at]          datetime2(0)  NOT NULL,
        [dw_timestamp_insert] DATETIME2(0)  NOT NULL CONSTRAINT [DF_demo_weather_station_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update] DATETIME2(0)  NOT NULL,
        CONSTRAINT [PK_arc_demo_weather_station] PRIMARY KEY CLUSTERED ([station_code])
    );
END
GO

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'demo_weather_reading'
)
BEGIN
    CREATE TABLE [arc].[demo_weather_reading] (
        [reading_id]          int           NOT NULL,
        [station_code]        varchar(8)    NULL,
        [measured_at]         datetime2(0)  NOT NULL,
        [temperature_c]       decimal(5,1)  NULL,
        [rainfall_mm]         decimal(6,1)  NULL,
        [changed_at]          datetime2(0)  NOT NULL,
        [dw_timestamp_insert] DATETIME2(0)  NOT NULL CONSTRAINT [DF_demo_weather_reading_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update] DATETIME2(0)  NOT NULL,
        CONSTRAINT [PK_arc_demo_weather_reading] PRIMARY KEY CLUSTERED ([reading_id])
    );
END
GO
