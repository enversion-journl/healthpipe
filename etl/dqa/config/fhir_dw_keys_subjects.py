# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
DQA subjects for the dw-keys on the flat fhir tables (DSA / mssql_target_staging), one per
table in ``DW_KEYS_CONFIG``, so a table that gets dw-keys gets the checks with it.

- **sentinel_rate** (daily): the rate of ``-1`` per key column, as observation. The one
  cap is on ``dw_ek_Borger``: above half the rows, a borger lookup has stopped working.
- **dw_sk_borger_reasons** (daily, observability): why ``dw_sk_Borger`` is ``-1``.
- **dw_keys_fresh_lookup** (weekly): the asset's lookup run again on every row; counts the
  rows whose stored keys or ``populationsansvar`` differ. Off for the fhir tables in
  ``FRESH_LOOKUP_OFF``.
- **referential_integrity** (weekly): every key resolves in its dimension, from the
  ``Type: FK`` dw-key columns in the FHIR lineage.

The checks cover soft-deleted fhir rows too: the assets set the keys on them as on live
rows.
"""

from __future__ import annotations

from dqa.model import Cadence, CheckSpecification, DqaSubject, Severity, Track
from dqa.references import dw_key_referential_specs, fhir_tables
from DSA.FHIR.SqlOnFhir.DWKeys_dfm import DW_KEYS_CONFIG
from DSA.FHIR.utils.sql_on_fhir.dw_keys import key_columns

_RES = "mssql_target_staging"  # DSA

_BORGER_SENTINEL_MAX_RATE = 0.5

# fhir tables whose fresh lookup is too heavy to run every week; listed before they get dw-keys.
FRESH_LOOKUP_OFF: frozenset[str] = frozenset(
    {
        "Condition",
        "Procedure",
        "Procedure_SupplementaryCode",
        "QuestionnaireResponse",
        "QuestionnaireResponse_item",
    }
)

_unknown = FRESH_LOOKUP_OFF - fhir_tables()
if _unknown:
    raise ValueError(f"FRESH_LOOKUP_OFF names tables without a fhir lineage: {sorted(_unknown)}")


def _subject(name: str) -> DqaSubject:
    cfg = DW_KEYS_CONFIG[name]
    table = f"fhir.{cfg.table}"
    sentinel_params: dict[str, object] = {"columns": key_columns(cfg)}
    if cfg.has_borger:
        sentinel_params["max_rate"] = {"dw_ek_Borger": _BORGER_SENTINEL_MAX_RATE}
    checks = [
        CheckSpecification(
            check_type="sentinel_rate",
            severity=Severity.WARN if cfg.has_borger else Severity.INFO,
            cadence=Cadence.DAILY,
            params=sentinel_params,
            name_suffix="dw_keys",
        )
    ]
    if cfg.has_borger:
        checks.append(
            CheckSpecification(
                check_type="dw_sk_borger_reasons",
                severity=Severity.INFO,
                cadence=Cadence.DAILY,
                params={"dw_keys": name},
            )
        )
    if cfg.table not in FRESH_LOOKUP_OFF:
        checks.append(
            CheckSpecification(
                check_type="dw_keys_fresh_lookup",
                severity=Severity.WARN,
                cadence=Cadence.WEEKLY,
                params={"dw_keys": name},
            )
        )
    return DqaSubject(
        name=f"fhir_dw_keys_{cfg.asset_suffix}",
        track=Track.FHIR,
        table=table,
        resource_key=_RES,
        identity_column=cfg.primary_keys[0],
        checks=(*checks, *dw_key_referential_specs(table, cadence=Cadence.WEEKLY)),
    )


FHIR_DW_KEYS_SUBJECTS: list[DqaSubject] = [_subject(name) for name in DW_KEYS_CONFIG]
