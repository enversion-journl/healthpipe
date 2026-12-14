# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Job for the CPR register's deliveries.

``cpr_ingest_job`` loads one delivery to ext, archives it, builds the union of
identities, updates the street and postcode lookups and then builds the Patient resources the
delivery has changed. The base extract is run manually with ``fil`` set in the run configuration.
"""

import dagster as dg

cpr_ingest_job = dg.define_asset_job(
    name="cpr_ingest_job",
    # The ref tables run between the archiving and the register's producer.
    selection=dg.AssetSelection.assets(
        "ext_cpr",
        "arc_cpr",
        "ref_patient_identity",
        "ref_cpr_vejadresse",
        "fhir_server_patient_cpr_dfm",
    ),
    description=(
        "Load the oldest unregistered CPR delivery from the DOL share to "
        "ext.cpr_*, merge it to arc.cpr_*, rebuild the union of identities, update the "
        "street and postcode lookups, and rebuild the Patient resources the delivery has "
        "changed. One delivery per run, so the order holds."
    ),
)

__all__ = ["cpr_ingest_job"]
