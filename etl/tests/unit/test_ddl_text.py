# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The DDL normaliser that the DDL text tests share."""

import pytest
from tests.utils.ddl_text import unbracket_identifiers

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            "CREATE TABLE [arc].[x] ([lille] INT, STOR INT)",
            "CREATE TABLE arc.x (lille INT, STOR INT)",
        ),
        ("OBJECT_ID(N'[arc].[x]') AND [a] = 1", "OBJECT_ID(N'[arc].[x]') AND a = 1"),
        (
            "EXEC(N'SELECT ''[a]'' FROM [b]'); SELECT [c]",
            "EXEC(N'SELECT ''[a]'' FROM [b]'); SELECT c",
        ),
        ("-- [arc].[x] isn't here\nSELECT [a]", "-- [arc].[x] isn't here\nSELECT a"),
        ("/* [a]\n[b] */ [c]", "/* [a]\n[b] */ c"),
        (
            "[fhir].[Procedure] ([end] INT) ON [PRIMARY]",
            "fhir.[Procedure] ([end] INT) ON [PRIMARY]",
        ),
        ("SELECT [my column], [År]", "SELECT [my column], År"),
    ],
    ids=[
        "mixed_file",
        "string_literal",
        "escaped_quote_in_string",
        "line_comment_with_apostrophe",
        "block_comment",
        "reserved_word",
        "name_that_needs_brackets",
    ],
)
def test_unbracket_identifiers(sql, expected):
    assert unbracket_identifiers(sql) == expected
