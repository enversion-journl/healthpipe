# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Registration/contract tests for the DocumentReference SOF pipeline.

Guards the wiring from the two IFDB transforms (epikrise + care_discharge_report)
into the SOF flat tables:
  IFDB transforms -> SOF documentreference view/materialization -> fhir.* tables.

Pure asset-graph + config/view-JSON validation (no live Aidbox/MSSQL). Mirrors
``test_procedure_pipeline_registration.py`` / ``test_servicerequest_pipeline_registration.py``.
"""

import json

import pytest
from DSA.FHIR.SqlOnFhir.DocumentReference_dfm import sof_documentreference_dfm
from DSA.FHIR.SqlOnFhir.DocumentReference_Recipient_dfm import (
    sof_documentreference_recipient_dfm,
)
from DSA.FHIR.utils.sql_on_fhir.sof_utils import VIEW_DEFINITIONS_DIR
from tests.utils.asset_graph_helpers import SOF_PREFIXES, assert_deps

_SOF_REQUIRED = {
    "fhir_sof_infrastructure",
    "fhir_server_documentreference_epikrise_dfm",
    "fhir_server_documentreference_care_discharge_report_dfm",
}


@pytest.mark.unit
class TestDocumentReferencePipelineRegistration:
    """Validate DocumentReference SOF wiring + view/config contracts."""

    def test_sof_documentreference_depends_on_both_transforms(self):
        assert_deps(
            sof_documentreference_dfm,
            "sof_documentreference_dfm",
            allowed_prefixes=SOF_PREFIXES,
            required=_SOF_REQUIRED,
        )

    def test_sof_recipient_depends_on_both_transforms(self):
        assert_deps(
            sof_documentreference_recipient_dfm,
            "sof_documentreference_recipient_dfm",
            allowed_prefixes=SOF_PREFIXES,
            required=_SOF_REQUIRED,
        )

    def test_recipient_view_foreach_iterates_recipients_extension(self):
        with open(VIEW_DEFINITIONS_DIR / "documentreference_recipient_view.json") as f:
            view_def = json.load(f)
        for_each = [block["forEach"] for block in view_def["select"] if "forEach" in block]
        assert len(for_each) == 1
        assert "urn:source:ifdb:document_reference_recipients" in for_each[0]
