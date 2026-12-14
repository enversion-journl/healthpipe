-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ----------------------------------------------------------------------------
-- arc.ils_ordvlev  (1:1 from ILS dbo.ordvlev) — sysdato delta
-- Goods-receipt lines.
-- ----------------------------------------------------------------------------

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'ils_ordvlev'
)
BEGIN
    CREATE TABLE [arc].[ils_ordvlev] (
        -- Source columns (1:1 from dbo.ordvlev)
        [prrowid]          varchar(36)    NOT NULL,
        [sgh]              varchar(8)     NULL,
        [lgr]              varchar(8)     NULL,
        [ordre]            int            NULL,
        [linie]            int            NULL,
        [levdto]           datetime       NULL,
        [levklk]           int            NULL,
        [modtant]          decimal(18,3)  NULL,
        [lgrlok]           varchar(16)    NULL,
        [batchnr]          varchar(24)    NULL,
        [faknr]            varchar(30)    NULL,
        [udlobdto]         datetime       NULL,
        [lagerantal]       decimal(18,3)  NULL,
        [sysdato]          datetime       NULL,
        [bruger]           varchar(6)     NULL,
        [seqnr]            int            NULL,
        [vnr]              varchar(24)    NULL,
        [varemodenh]       varchar(40)    NULL,
        [lotnr]            varchar(24)    NULL,
        [beholder]         varchar(40)    NULL,
        [beholdertype]     varchar(16)    NULL,
        [wmssendt]         varchar(16)    NULL,
        [pladslagt]        bit            NULL,
        [delleverancenr]   int            NULL,
        [udlevenh]         varchar(40)    NULL,
        [bem]              varchar(100)   NULL,
        [lvnr##1]          varchar(168)   NULL,
        [lvnr##2]          varchar(168)   NULL,
        [lvnr##3]          varchar(168)   NULL,
        [lvnr##4]          varchar(168)   NULL,
        [sw_erstat]        bit            NULL,
        [Pro2SrcPDB]       varchar(12)    NULL,
        [pro2created]      datetime       NULL,
        [pro2modified]     datetime       NULL,

        -- DWH audit columns
        [dw_timestamp_insert]   DATETIME2(0)   NOT NULL CONSTRAINT [DF_ils_ordvlev_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]   DATETIME2(0)   NOT NULL CONSTRAINT [DF_ils_ordvlev_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),

        CONSTRAINT [PK_arc_ils_ordvlev] PRIMARY KEY CLUSTERED ([prrowid])
    );
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_ils_ordvlev_dw_timestamp_update'
      AND object_id = OBJECT_ID(N'[arc].[ils_ordvlev]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_ils_ordvlev_dw_timestamp_update]
        ON [arc].[ils_ordvlev] ([dw_timestamp_update] DESC);
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_ils_ordvlev_sysdato'
      AND object_id = OBJECT_ID(N'[arc].[ils_ordvlev]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_ils_ordvlev_sysdato]
        ON [arc].[ils_ordvlev] ([sysdato] DESC);
END
GO

-- Serves the order-header and order-line deltas in pre_stg_Varemodtagelse_ils.
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_ils_ordvlev_sgh_lgr_ordre'
      AND object_id = OBJECT_ID(N'[arc].[ils_ordvlev]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_ils_ordvlev_sgh_lgr_ordre]
        ON [arc].[ils_ordvlev] ([sgh], [lgr], [ordre]);
END
GO
