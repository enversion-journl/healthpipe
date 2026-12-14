# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Contract tests for the fct.Indkoeb staging (ILS dbo.indkob).

The staging must bind its checkpoint once and stage only columns the archive holds.
"""

import re
import sys

import DSA.SQL.staging.stg_fct_Indkoeb_ils  # noqa: F401
import pytest
from DSI.mssql.archive.ils_archive_configs import ils_dfm_archive_configs

pytestmark = [pytest.mark.unit, pytest.mark.erp]

_stg = sys.modules["DSA.SQL.staging.stg_fct_Indkoeb_ils"]


class TestStaging:
    def test_delta_binds_the_checkpoint_once_and_full_load_not_at_all(self):
        assert _stg.build_sql(delta=True).count("?") == 1
        assert "?" not in _stg.build_sql(delta=False)

    def test_staged_source_columns_are_archived(self):
        cfg = next(c for c in ils_dfm_archive_configs if c.target_table == "ils_indkob")
        archived = {"prrowid", *cfg.non_key_columns, "dw_timestamp_update"}
        used = set(re.findall(r"\bi\.\[?(\w+)", _stg.build_sql(False)))
        assert used and used <= archived

    def test_sgh_rnr_is_not_used(self):
        assert "sgh_rnr" not in _stg.build_sql(False)
