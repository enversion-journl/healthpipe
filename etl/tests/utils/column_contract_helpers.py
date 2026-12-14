# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Column lists of an ERP chain's artifacts, for tests that staging, MERGE and DDL agree."""

import re
from pathlib import Path

ETL = Path(__file__).resolve().parents[2]
DDL = ETL / "infrastructure" / "ddl" / "tables" / "erp"


def ddl_columns(file: str, schema: str, table: str) -> list[str]:
    """Column names of ``[schema].[table]`` in the ERP DDL ``file``, in DDL order."""
    ddl = (DDL / file).read_text(encoding="utf-8")
    body = re.search(rf"CREATE TABLE \[{schema}\]\.\[{table}\]\s*\((.*?)\n    \) ON", ddl, re.S)
    assert body, f"CREATE TABLE [{schema}].[{table}] not found in {file}"
    return re.findall(r"^\s+\[(\w+)\]", body.group(1), re.M)


def selected_aliases(sql: str, into: str) -> list[str]:
    """Aliases of the last SELECT before ``INTO into``, one column per line."""
    select = sql.split(f"INTO {into}")[0].rsplit("SELECT", 1)[1]
    return [
        re.search(r"(\w+)\s*$", line.strip().rstrip(",")).group(1)
        for line in select.strip().splitlines()
    ]
