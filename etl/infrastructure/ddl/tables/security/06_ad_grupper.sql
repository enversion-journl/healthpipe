-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

/*============================================================
  AD Group Tables — ADGruppe, ADGruppeMedlem
  Target:  sec schema
  Dependencies: sec schema (created by common/00_schemas.sql)
============================================================*/

/*------------------------------------------------------------
  sec.ADGruppe
  One row per AD group under the HealthPipe OU, including empty groups
  and groups the parser does not recognise (gruppetype 'Ukendt').
  PK = (gruppe)
------------------------------------------------------------*/
IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'sec' AND TABLE_NAME = 'ADGruppe'
)
BEGIN
    CREATE TABLE [sec].[ADGruppe] (
        [gruppe]              NVARCHAR(256)  NOT NULL,
        [gruppe_dn]           NVARCHAR(1024) NOT NULL,
        [gruppetype]          NVARCHAR(20)   NOT NULL,
        [Sikkerhedsdomaene]   NVARCHAR(50)   NULL,
        [Rolle]               CHAR(1)        NULL,
        [Populationsansvar]   NVARCHAR(50)   NULL,
        [SOR_kode]            NVARCHAR(25)   NULL,
        [antal_brugere]       INT            NOT NULL,
        [dw_timestamp_update] DATETIME2      NOT NULL CONSTRAINT [DF_ADGruppe_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),

        CONSTRAINT [PK_ADGruppe]
            PRIMARY KEY CLUSTERED ([gruppe])
    );
END;
GO

/*------------------------------------------------------------
  sec.ADGruppeMedlem
  One row per (gruppe, bruger). medlem_via is the nested group the
  user came through, or '' for a direct member. No foreign key to
  sec.ADGruppe: both tables are reloaded with TRUNCATE.
  PK = (gruppe, bruger)
------------------------------------------------------------*/
IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'sec' AND TABLE_NAME = 'ADGruppeMedlem'
)
BEGIN
    CREATE TABLE [sec].[ADGruppeMedlem] (
        [gruppe]              NVARCHAR(256)  NOT NULL,
        [bruger]              NVARCHAR(50)   NOT NULL,
        [medlem_via]          NVARCHAR(256)  NOT NULL,
        [dw_timestamp_update] DATETIME2      NOT NULL CONSTRAINT [DF_ADGruppeMedlem_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),

        CONSTRAINT [PK_ADGruppeMedlem]
            PRIMARY KEY CLUSTERED ([gruppe], [bruger])
    );
END;
GO
