# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""SQL on FHIR: RelatedPerson extraction using DFM checkpoint."""

from DSA.FHIR.utils.sql_on_fhir.sof_dfm_factory import create_sof_dfm_asset

sof_related_person_dfm = create_sof_dfm_asset(
    asset_name="sof_related_person_dfm",
    config_key="related_person_view",
    deps=["fhir_sof_infrastructure", "fhir_server_patient_dfm", "fhir_server_patient_cpr_dfm"],
)
