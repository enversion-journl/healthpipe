-- SPDX-FileCopyrightText: 2026 Enversion Journl ApS
-- SPDX-License-Identifier: AGPL-3.0-or-later
--
-- This file is part of Healthpipe. See the LICENSE file in the project
-- root for the full AGPL-3.0 license text.

-- ----------------------------------------------------------------------------
-- arc.ils_ordvare  (1:1 from ILS dbo.ordvare) — sysdato delta
-- Order lines, grain (sgh, lgr, ordre, linie). The line itself accumulates
-- ordered/delivered/invoiced quantities. kontakt and ansvarlig can hold a
-- person's name; they are archived 1:1 but not carried further.
-- ----------------------------------------------------------------------------

IF NOT EXISTS (
    SELECT 1 FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'arc' AND TABLE_NAME = 'ils_ordvare'
)
BEGIN
    CREATE TABLE [arc].[ils_ordvare] (
        -- Source columns (1:1 from dbo.ordvare)
        [prrowid]          varchar(36)    NOT NULL,
        [sgh]              varchar(8)     NULL,
        [lgr]              varchar(8)     NULL,
        [ordre]            int            NULL,
        [linie]            int            NULL,
        [vnr]              varchar(24)    NULL,
        [aftale]           varchar(12)    NULL,
        [sgh_rnr]          varchar(8)     NULL,
        [rnr]              varchar(16)    NULL,
        [tlflok]           varchar(8)     NULL,
        [kontakt]          varchar(80)    NULL,
        [levdto]           datetime       NULL,
        [levplan]          varchar(4)     NULL,
        [bestant]          decimal(18,3)  NULL,
        [levant]           decimal(18,3)  NULL,
        [ankomstant]       decimal(18,3)  NULL,
        [fakant]           decimal(18,3)  NULL,
        [enhpris]          decimal(19,4)  NULL,
        [branche]          varchar(10)    NULL,
        [bvnr]             varchar(24)    NULL,
        [lvnr]             varchar(40)    NULL,
        [pakstr]           int            NULL,
        [varerabbel]       decimal(17,2)  NULL,
        [varerabpct]       decimal(17,2)  NULL,
        [slutlev]          bit            NULL,
        [slutankomst]      bit            NULL,
        [slutfakt]         bit            NULL,
        [haster]           bit            NULL,
        [er_bestilt]       bit            NULL,
        [priskontrol]      varchar(4)     NULL,
        [edi_status]       varchar(4)     NULL,
        [sw_levplan]       bit            NULL,
        [reflinie]         varchar(40)    NULL,
        [sysdato]          datetime       NULL,
        [bruger]           varchar(6)     NULL,
        [seqnr]            int            NULL,
        [type]             varchar(6)     NULL,
        [oprdto]           datetime       NULL,
        [oprtid]           int            NULL,
        [oprini]           varchar(6)     NULL,
        [kto]              varchar(28)    NULL,
        [projnr]           varchar(20)    NULL,
        [doi]              varchar(8)     NULL,
        [disp1]            varchar(16)    NULL,
        [brik]             int            NULL,
        [levklk]           int            NULL,
        [ordreenh]         varchar(40)    NULL,
        [varemodenh]       varchar(40)    NULL,
        [fakturaenh]       varchar(40)    NULL,
        [sw_fly]           bit            NULL,
        [ansvarlig]        varchar(200)   NULL,
        [formaal]          varchar(24)    NULL,
        [lotnr]            varchar(24)    NULL,
        [tracknr]          varchar(40)    NULL,
        [ankomstoper]      varchar(20)    NULL,
        [ankomstdto]       datetime       NULL,
        [ankomstklk]       int            NULL,
        [ankomsttxt]       varchar(80)    NULL,
        [aflevoper]        varchar(20)    NULL,
        [aflevdto]         datetime       NULL,
        [aflevklk]         int            NULL,
        [aflevtxt]         varchar(80)    NULL,
        [aflevstreg]       varchar(40)    NULL,
        [id]               int            NULL,
        [kurvnr]           int            NULL,
        [maerke]           varchar(10)    NULL,
        [lvnrstrip]        varchar(40)    NULL,
        [gtin]             varchar(36)    NULL,
        [eksrefnr]         varchar(40)    NULL,
        [eksreflinie]      varchar(40)    NULL,
        [sw_erstat]        bit            NULL,
        [Pro2SrcPDB]       varchar(12)    NULL,
        [pro2created]      datetime       NULL,
        [pro2modified]     datetime       NULL,
        [bookingid]        varchar(30)    NULL,
        [kundeid]          int            NULL,
        [kundesortimentid] int            NULL,
        [wmsstart]         datetime       NULL,
        [sw_punchout]      bit            NULL,
        [kurvid]           int            NULL,

        -- DWH audit columns
        [dw_timestamp_insert]   DATETIME2(0)   NOT NULL CONSTRAINT [DF_ils_ordvare_dw_timestamp_insert] DEFAULT SYSUTCDATETIME(),
        [dw_timestamp_update]   DATETIME2(0)   NOT NULL CONSTRAINT [DF_ils_ordvare_dw_timestamp_update] DEFAULT SYSUTCDATETIME(),

        CONSTRAINT [PK_arc_ils_ordvare] PRIMARY KEY CLUSTERED ([prrowid])
    );
END
GO

-- Serves the pre_stg delta read (dw_timestamp_update > checkpoint).
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_ils_ordvare_dw_timestamp_update'
      AND object_id = OBJECT_ID(N'[arc].[ils_ordvare]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_ils_ordvare_dw_timestamp_update]
        ON [arc].[ils_ordvare] ([dw_timestamp_update] DESC);
END
GO

-- Serves checkpoint_query MAX([sysdato]).
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_ils_ordvare_sysdato'
      AND object_id = OBJECT_ID(N'[arc].[ils_ordvare]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_ils_ordvare_sysdato]
        ON [arc].[ils_ordvare] ([sysdato] DESC);
END
GO

-- Serves the pre_stg delta read of lines whose order header changed.
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'IX_arc_ils_ordvare_ordre'
      AND object_id = OBJECT_ID(N'[arc].[ils_ordvare]')
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_arc_ils_ordvare_ordre]
        ON [arc].[ils_ordvare] ([ordre]) INCLUDE ([sgh], [lgr]);
END
GO
