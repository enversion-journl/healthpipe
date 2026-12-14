# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DQA check implementations.

Importing this package registers every reusable check type in
``dqa.registry.CHECK_TYPES``. Add a new reusable check by dropping a module here
that calls ``@register_check`` and importing it below.
"""

from dqa.checks import (  # noqa: F401  (imported for registration side effects)
    archive_fhir_reconciliation,
    chain,
    completeness,
    custom_sql,
    dso_reconciliation,
    dw_keys,
    fhir_server_reconciliation,
    freshness,
    not_null,
    patient_arc_integrity,
    referential_integrity,
    row_parity,
    sentinel_rate,
    sof_view_reconciliation,
    source_archive_reconciliation,
    uniqueness,
)

__all__ = [
    "not_null",
    "sentinel_rate",
    "uniqueness",
    "referential_integrity",
    "archive_fhir_reconciliation",
    "source_archive_reconciliation",
    "completeness",
    "custom_sql",
    "chain",
    "patient_arc_integrity",
    "fhir_server_reconciliation",
    "sof_view_reconciliation",
    "dso_reconciliation",
    "dw_keys",
]
