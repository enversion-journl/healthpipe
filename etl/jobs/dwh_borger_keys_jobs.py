# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The nightly job that carries borger changes into the DWH tables' dw_sk_Borger.

A table's writer sets the keys on its new rows, and the source's publish job on its changed
rows. This job re-evaluates every registered table after ``ifdb_dfm_daily_job`` has rebuilt
dim.Borger, also on nights the source does not publish, and syncs each table's changed rows to
DSO. A table whose writer's last run has not succeeded is left out, so rows from a writer run
that failed do not reach DSO this way.
"""

import dagster as dg
from DSA.SQL.borger_keys.factory import GROUP_NAME

dwh_borger_keys_job = dg.define_asset_job(
    name="dwh_borger_keys_job",
    # The borger-key assets and the DSO sync of each table, which depends on its asset.
    selection=dg.AssetSelection.groups(GROUP_NAME).downstream(depth=1),
    description=(
        "Set dw_sk_Borger and populationsansvar on every DWH table in BORGER_KEYS_CONFIG from "
        "dim.Borger and sync the changed rows to DSO, except for a table whose writer's last "
        "run has not succeeded. Requested by "
        "dwh_borger_keys_sensor after ifdb_dfm_daily_job."
    ),
)

__all__ = ["dwh_borger_keys_job"]
