# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
DQA subjects for the borger keys on the DWH tables (DSA / mssql_target_staging), one per table
in ``BORGER_KEYS_CONFIG``, so a table that gets the keys gets the checks with it.

- **sentinel_rate** (daily, observation): the rate of ``-1`` in ``dw_sk_Borger``.
- **dw_sk_borger_reasons** (daily, observation): why ``dw_sk_Borger`` is ``-1``.
- **dw_keys_fresh_lookup** (weekly): the asset's lookup run again on every row; counts the
  rows whose stored ``dw_sk_Borger`` or ``populationsansvar`` differ.

``referential_integrity`` on ``dw_sk_Borger`` comes from the table's lineage, on the table's
own DWH subject, and runs in ``dqa_dwh_weekly_job`` with the table's other referential checks.
``dw_keys_fresh_lookup`` also counts a stored ``dw_sk_Borger`` that is missing from
``dim.Borger``. The subjects have their own source, so ``dqa_dwh_borger_keys_*_job`` runs
after ``dwh_borger_keys_job`` without the rest of the DWH checks.
"""

from __future__ import annotations

from dqa.model import Cadence, CheckSpecification, DqaSubject, Severity, Track
from DSA.SQL.borger_keys.config import BORGER_KEYS_CONFIG

_RES = "mssql_target_staging"  # DSA

SOURCE = "borger_keys"


def _subject(name: str) -> DqaSubject:
    cfg = BORGER_KEYS_CONFIG[name]
    params = {"borger_keys": name}
    return DqaSubject(
        name=cfg.asset_name,
        track=Track.DWH,
        table=f"{cfg.schema}.{cfg.table}",
        resource_key=_RES,
        identity_column=f"dw_ek_{cfg.table}",  # PK convention: dw_ek_<Table>
        source=SOURCE,
        checks=(
            CheckSpecification(
                check_type="sentinel_rate",
                severity=Severity.INFO,
                cadence=Cadence.DAILY,
                params={"columns": ["dw_sk_Borger"]},
                name_suffix="dw_sk_borger",
            ),
            CheckSpecification(
                check_type="dw_sk_borger_reasons",
                severity=Severity.INFO,
                cadence=Cadence.DAILY,
                params=params,
            ),
            CheckSpecification(
                check_type="dw_keys_fresh_lookup",
                severity=Severity.WARN,
                cadence=Cadence.WEEKLY,
                params=params,
            ),
        ),
    )


DWH_BORGER_KEYS_SUBJECTS: list[DqaSubject] = [_subject(name) for name in BORGER_KEYS_CONFIG]
