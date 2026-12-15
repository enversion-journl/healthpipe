-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- Creates the source database demo_clinic for the Demo Clinic example.
-- Demo Clinic is a made-up group of blood donation clinics. All data is fictional.
-- The donor codes (P001 to P009) are pseudonyms. They identify no real person.
-- The script drops and creates the two tables, so you can run it again.

IF DB_ID(N'demo_clinic') IS NULL
    CREATE DATABASE [demo_clinic];
GO

USE [demo_clinic];
GO

DROP TABLE IF EXISTS [dbo].[donation];
DROP TABLE IF EXISTS [dbo].[clinic];
GO

CREATE TABLE [dbo].[clinic] (
    [clinic_code]  varchar(8)    NOT NULL PRIMARY KEY,
    [clinic_name]  nvarchar(60)  NULL,
    [donor_chairs] int           NULL,
    [is_active]    bit           NULL,
    [changed_at]   datetime2(0)  NOT NULL
);

CREATE TABLE [dbo].[donation] (
    [donation_id] int           NOT NULL PRIMARY KEY,
    [clinic_code] varchar(8)    NULL,
    [donor_code]  varchar(8)    NULL,
    [donated_at]  datetime2(0)  NOT NULL,
    [volume_ml]   int           NULL,
    [changed_at]  datetime2(0)  NOT NULL
);
GO

INSERT INTO [dbo].[clinic] ([clinic_code], [clinic_name], [donor_chairs], [is_active], [changed_at])
VALUES
    ('C01', N'Northside Clinic', 6, 1, '2026-01-05 08:00:00'),
    ('C02', N'Harbour Clinic', 4, 1, '2026-01-05 08:00:00'),
    ('c03 ', N'Old Town Clinic', 2, 0, '2026-01-05 08:00:00');

INSERT INTO [dbo].[donation] ([donation_id], [clinic_code], [donor_code], [donated_at], [volume_ml], [changed_at])
VALUES
    (1, 'C01', 'P001', '2026-01-06 09:00:00', 450, '2026-01-06 09:30:00'),
    (2, 'C01', 'P002', '2026-01-06 10:00:00', 470, '2026-01-06 10:30:00'),
    (3, 'C01', 'P003', '2026-01-06 11:30:00', 430, '2026-01-06 12:00:00'),
    (4, 'C02', 'P004', '2026-01-06 09:15:00', 460, '2026-01-06 09:45:00'),
    (5, 'C02', 'P005', '2026-01-06 10:45:00', 440, '2026-01-06 11:15:00'),
    (6, 'C02', 'P006', '2026-01-06 13:00:00', 480, '2026-01-06 13:30:00'),
    (7, 'C03', 'P007', '2026-01-06 10:00:00', 420, '2026-01-06 10:30:00'),
    (8, 'C03', 'P008', '2026-01-06 14:00:00', 450, '2026-01-06 14:30:00'),
    (9, 'C99', 'P009', '2026-01-06 12:00:00', 455, '2026-01-06 12:30:00');
GO
