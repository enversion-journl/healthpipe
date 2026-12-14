-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Creates the source database demo_weather for the Demo Weather example.
-- Demo Weather is a made-up network of weather stations. All data is fictional.
-- The script drops and creates the two tables, so you can run it again.

IF DB_ID(N'demo_weather') IS NULL
    CREATE DATABASE [demo_weather];
GO

USE [demo_weather];
GO

DROP TABLE IF EXISTS [dbo].[reading];
DROP TABLE IF EXISTS [dbo].[station];
GO

CREATE TABLE [dbo].[station] (
    [station_code] varchar(8)    NOT NULL PRIMARY KEY,
    [station_name] nvarchar(60)  NULL,
    [elevation_m]  int           NULL,
    [is_active]    bit           NULL,
    [changed_at]   datetime2(0)  NOT NULL
);

CREATE TABLE [dbo].[reading] (
    [reading_id]    int           NOT NULL PRIMARY KEY,
    [station_code]  varchar(8)    NULL,
    [measured_at]   datetime2(0)  NOT NULL,
    [temperature_c] decimal(5,1)  NULL,
    [rainfall_mm]   decimal(6,1)  NULL,
    [changed_at]    datetime2(0)  NOT NULL
);
GO

INSERT INTO [dbo].[station] ([station_code], [station_name], [elevation_m], [is_active], [changed_at])
VALUES
    ('ST01', N'Hilltop', 412, 1, '2026-01-05 08:00:00'),
    ('ST02', N'Lakeside', 35, 1, '2026-01-05 08:00:00'),
    ('st03 ', N'Old Mill', 120, 0, '2026-01-05 08:00:00');

INSERT INTO [dbo].[reading] ([reading_id], [station_code], [measured_at], [temperature_c], [rainfall_mm], [changed_at])
VALUES
    (1, 'ST01', '2026-01-06 06:00:00', -2.5, 0.0, '2026-01-06 06:05:00'),
    (2, 'ST01', '2026-01-06 12:00:00', 1.5, 0.4, '2026-01-06 12:05:00'),
    (3, 'ST01', '2026-01-06 18:00:00', -0.5, 1.2, '2026-01-06 18:05:00'),
    (4, 'ST02', '2026-01-06 06:00:00', 0.5, 0.0, '2026-01-06 06:05:00'),
    (5, 'ST02', '2026-01-06 12:00:00', 3.0, 2.1, '2026-01-06 12:05:00'),
    (6, 'ST02', '2026-01-06 18:00:00', 2.0, 0.8, '2026-01-06 18:05:00'),
    (7, 'ST03', '2026-01-06 12:00:00', 1.0, 0.0, '2026-01-06 12:05:00'),
    (8, 'ST99', '2026-01-06 12:00:00', 4.5, 0.0, '2026-01-06 12:05:00');
GO
