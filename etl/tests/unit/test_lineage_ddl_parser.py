# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

from __future__ import annotations

import textwrap

import pytest
from data_lineage.tools.lineage_ddl_check.ddl_parser import DdlParseError, parse_ddl

pytestmark = pytest.mark.unit


def _write(tmp_path, rel, text):
    p = tmp_path / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(textwrap.dedent(text), encoding="utf-8")
    return p


def _table(name: str, body: str) -> str:
    return f"CREATE TABLE {name} (\n{body}\n) ON [PRIMARY];\nGO\n"


_ID_A = "[id] INT NOT NULL,\n[a] INT NULL"


@pytest.mark.parametrize(
    ("rel", "ddl", "expected"),
    [
        pytest.param(
            "erp/02_dims.sql",
            """
            IF NOT EXISTS (SELECT * FROM sys.objects
                WHERE object_id = OBJECT_ID(N'[dim].[Kontoplan]') AND type = 'U')
            BEGIN
                CREATE TABLE [dim].[Kontoplan](
                    [dw_ek_Kontoplan] INT NOT NULL,
                    [kontonummer] NVARCHAR(255) NULL,
                    [Beloeb] DECIMAL(30, 12) NULL,
                    CONSTRAINT [PK_Dim_Kontoplan] PRIMARY KEY CLUSTERED ([dw_ek_Kontoplan] ASC)
                ) ON [PRIMARY];
            END
            GO
            CREATE NONCLUSTERED INDEX [IX_x] ON [dim].[Kontoplan] ([kontonummer]) ON [PRIMARY];
            GO
            """,
            {"dim.Kontoplan": ("dw_ek_Kontoplan", "kontonummer", "Beloeb")},
            id="wrapper-constraint-index-and-go-ignored",
        ),
        pytest.param(
            "fhir/01_tables.sql",
            _table(
                "[fhir].[Patient]",
                "[patient_id] NVARCHAR(255) NOT NULL,\n"
                "-- Identifiers (dk-core slices)\n"
                "[patient_ssn] NVARCHAR(10) NULL,\n"
                "[dw_timestamp_insert] DATETIME2 NULL",
            ),
            {"fhir.Patient": ("patient_id", "patient_ssn", "dw_timestamp_insert")},
            id="in-body-line-comment",
        ),
        pytest.param(
            "meta/01.sql", _table("[meta].[Watermark]", "[id] INT NOT NULL"), {}, id="non-target"
        ),
        pytest.param(
            "migrations/20260101_x.sql",
            _table("[dim].[Foo]", "[id] INT NOT NULL"),
            {},
            id="migrations-dir-excluded",
        ),
        pytest.param(
            "fhir/01.sql",
            _table(
                "[fhir].[Foo]",
                "[a] NVARCHAR(50) NOT NULL DEFAULT N'',\n"
                "[b] NVARCHAR(50) NOT NULL DEFAULT N'curated_set',\n"
                "[c] INT NULL",
            ),
            {"fhir.Foo": ("a", "b", "c")},
            id="n-string-defaults",
        ),
        pytest.param(
            "dim/01.sql",
            _table(
                "[dim].[Foo]",
                "[id] INT NOT NULL, /* this, has a comma and (a paren) */\n[a] INT NULL",
            ),
            {"dim.Foo": ("id", "a")},
            id="block-comment-with-comma-and-paren",
        ),
        pytest.param(
            "dim/01.sql",
            b"CREATE TABLE [dim].[Foo] (\r\n  [id] INT NOT NULL,\r\n  [a] INT NULL\r\n) ON [PRIMARY];\r\nGO\r\n",
            {"dim.Foo": ("id", "a")},
            id="crlf",
        ),
        pytest.param(
            "dim/01.sql",
            "CREATE TABLE [dim].[Foo] (\n[id] INT NOT NULL,\n[a] INT NULL\n) ON [PRIMARY]\nGO\n"
            "CREATE TABLE [dim].[Bar] (\n[id] INT NOT NULL,\n[b] INT NULL\n) ON [PRIMARY]\nGO\n",
            {"dim.Foo": ("id", "a"), "dim.Bar": ("id", "b")},
            id="several-tables-without-semicolon",
        ),
        pytest.param(
            "dim/01.sql",
            "create table [dim].[Foo] (\n[id] int not null,\n[a] int null\n);\n",
            {"dim.Foo": ("id", "a")},
            id="lowercase-keyword",
        ),
        # Schema matching is case-insensitive, but the key preserves the source casing.
        pytest.param(
            "dim/01.sql",
            _table("[Dim].[Foo]", _ID_A),
            {"Dim.Foo": ("id", "a")},
            id="mixed-case-schema",
        ),
        pytest.param(
            "fhir/01.sql",
            _table(
                "[fhir].[Encounter_Location]",
                "[encounter_id] NVARCHAR(255) NOT NULL,\n"
                "[location_id] NVARCHAR(255) NOT NULL,\n"
                "[location_period_start] DATETIME2 NULL,\n"
                "PRIMARY KEY CLUSTERED (\n[encounter_id],\n[location_id],\n[location_period_start]\n)",
            ),
            {"fhir.Encounter_Location": ("encounter_id", "location_id", "location_period_start")},
            id="multiline-anonymous-primary-key",
        ),
        pytest.param(
            "dim/01.sql",
            _table(
                "[dim].[Foo]",
                "[id] INT NOT NULL,\n[label] NVARCHAR(50) NOT NULL DEFAULT ')close',\n[other] INT NULL",
            ),
            {"dim.Foo": ("id", "label", "other")},
            id="string-default-with-close-paren",
        ),
        pytest.param(
            "dim/01.sql",
            _table(
                "[dim].[Foo]",
                "[id] INT NOT NULL,\n[label] NVARCHAR(50) NOT NULL DEFAULT 'a,b',\n[other] INT NULL",
            ),
            {"dim.Foo": ("id", "label", "other")},
            id="string-default-with-comma",
        ),
        pytest.param(
            "dim/01.sql",
            _table(
                "[dim].[Foo]",
                "[id] INT NOT NULL,\n[label] NVARCHAR(50) NOT NULL DEFAULT '(open',\n[other] INT NULL",
            ),
            {"dim.Foo": ("id", "label", "other")},
            id="string-default-with-open-paren",
        ),
        pytest.param(
            "dim/01.sql",
            _table(
                "[dim].[Foo]",
                "[id] INT NOT NULL,\n[label] NVARCHAR(50) NOT NULL DEFAULT 'it''s,a)mess',\n[other] INT NULL",
            ),
            {"dim.Foo": ("id", "label", "other")},
            id="string-default-with-escaped-quote",
        ),
    ],
)
def test_parse_ddl(tmp_path, rel, ddl, expected):
    path = tmp_path / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(ddl, bytes):
        path.write_bytes(ddl)
    else:
        path.write_text(textwrap.dedent(ddl), encoding="utf-8")
    tables = parse_ddl(tmp_path, ("dim", "fct", "fhir"))
    assert {name: table.columns for name, table in tables.items()} == expected


def test_duplicate_table_raises(tmp_path):
    _write(tmp_path, "a.sql", "CREATE TABLE [dim].[Foo] ([id] INT NOT NULL);\nGO\n")
    _write(tmp_path, "b.sql", "CREATE TABLE [dim].[Foo] ([id] INT NOT NULL);\nGO\n")
    with pytest.raises(DdlParseError):
        parse_ddl(tmp_path, ("dim", "fct", "fhir"))


def test_unclassifiable_item_raises(tmp_path):
    _write(
        tmp_path,
        "a.sql",
        "CREATE TABLE [dim].[Foo] ([id] INT NOT NULL, GIBBERISH) ON [PRIMARY];\nGO\n",
    )
    with pytest.raises(DdlParseError):
        parse_ddl(tmp_path, ("dim", "fct", "fhir"))
