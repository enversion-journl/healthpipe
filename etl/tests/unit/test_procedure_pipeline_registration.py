# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Registration/contract tests for the Procedure DFM pipeline.

Guards the wiring from the archive tables through the two Procedure DFM
transforms:
  arc.ifdb_administrative_procedure / arc.ifdb_ris_ydelse (+suppl codes)
    -> fhir_server_procedure_*_dfm -> sof_procedure*_dfm -> fhir.* tables.

SOF/DSO moved to the DFM path : the last Procedure producer
(``fhir_server_aktivitetsresultat_dfm``) is DFM, and ``sof_procedure_dfm``
names all three producers as deps.

Pure asset-graph + config/view-JSON validation (no live Aidbox/MSSQL). Mirrors
``test_condition_pipeline_registration.py``.
"""

import pytest
from DSA.FHIR.Procedure.Procedure_IFDB_AdminProc_dfm import fhir_server_procedure_admin_proc_dfm
from DSA.FHIR.Procedure.Procedure_IFDB_RisYdelse_dfm import fhir_server_procedure_ris_ydelse_dfm
from DSA.FHIR.SqlOnFhir.Procedure_dfm import sof_procedure_dfm
from tests.utils.asset_graph_helpers import (
    DFM_PRODUCER_PREFIXES,
    SOF_PREFIXES,
    assert_deps,
)


@pytest.mark.unit
class TestProcedurePipelineRegistration:
    """Validate Procedure DFM wiring + SOF config/view contracts."""

    def test_admin_proc_dfm_depends_on_archive_and_upstreams(self):
        assert_deps(
            fhir_server_procedure_admin_proc_dfm,
            "fhir_server_procedure_admin_proc_dfm",
            allowed_prefixes=DFM_PRODUCER_PREFIXES,
            required={
                "arc_administrative_procedure_ifdb",
                "arc_adm_procedure_suppl_codes_ifdb",
                "fhir_server_patient_dfm",
                "fhir_server_encounter_dfm",
                "fhir_server_eoc_dfm",
            },
        )

    def test_ris_ydelse_dfm_depends_on_archive_and_upstreams(self):
        assert_deps(
            fhir_server_procedure_ris_ydelse_dfm,
            "fhir_server_procedure_ris_ydelse_dfm",
            allowed_prefixes=DFM_PRODUCER_PREFIXES,
            required={
                "arc_ris_ydelse_ifdb",
                "fhir_server_patient_dfm",
                "fhir_server_encounter_dfm",
                "fhir_server_eoc_dfm",
                # Ordering dep: basedOn → ServiceRequest must post before the
                # RIS Procedure in the same base-job run (a dangling reference
                # only heals if the RIS row is touched again — maybe never).
                "fhir_server_service_request_dfm",
            },
        )

    def test_sof_procedure_names_every_producer(self):
        """SOF moved to the DFM group; every producer is an explicit dep."""
        assert_deps(
            sof_procedure_dfm,
            "sof_procedure_dfm",
            allowed_prefixes=SOF_PREFIXES,
            required={
                "fhir_sof_infrastructure",
                "fhir_server_procedure_admin_proc_dfm",
                "fhir_server_procedure_ris_ydelse_dfm",
                "fhir_server_aktivitetsresultat_dfm",
            },
        )
