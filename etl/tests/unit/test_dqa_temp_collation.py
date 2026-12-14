# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Pin DQA ##temp DDL to COLLATE DATABASE_DEFAULT.

tempdb inherits the instance collation (SQL_Latin1 on QA/Prod) while
healthpipe_staging is Danish_Norwegian_CI_AS. Char columns on ##dqa_fhir_ids /
##dqa_recon must be collated at CREATE TABLE -- not on the
join -- so IX_dqa_fhir_ids / IX_dqa_recon stay sargable.

String-level only; no live MSSQL.
"""

import pytest
from dqa.checks.fhir_server import _stage_ddl as fhir_ddl
from dqa.checks.source_archive_reconciliation import _stage_ddl as recon_ddl

pytestmark = pytest.mark.unit


def test_fhir_ids_stage_ddl_collates_id():
    sql = fhir_ddl("##dqa_fhir_ids_abc")
    assert sql == (
        "CREATE TABLE ##dqa_fhir_ids_abc ([id] NVARCHAR(255) COLLATE DATABASE_DEFAULT NOT NULL)"
    )


def test_recon_stage_ddl_collates_keys_not_within_bound():
    sql = recon_ddl("##dqa_recon_abc", ["k0", "k1"])
    assert "[k0] NVARCHAR(255) COLLATE DATABASE_DEFAULT NULL" in sql
    assert "[k1] NVARCHAR(255) COLLATE DATABASE_DEFAULT NULL" in sql
    assert "[within_bound] INT NULL" in sql
    # COLLATE must not be applied to the INT column.
    int_part = sql.split("[within_bound]", 1)[1]
    assert "COLLATE" not in int_part
