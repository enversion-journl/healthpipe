# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Registration/contract tests for the ServiceRequest DFM pipeline.

Guards the wiring from the archive tables through the ServiceRequest DFM
transform into the SOF flat tables:
  arc.ifdb_henvisning (+historik, +referralinformation) / arc.ifdb_ris_ydelse
    -> fhir_server_service_request_dfm -> sof_service_request[_tillaegskode]_dfm
    -> fhir.* tables.

Unlike Condition and Procedure, the SOF/DSO layer moves to DFM in this batch:
both producers of fhir.ServiceRequest (this asset and the rehabilitation-plan
slice) are on the DFM path, so nothing is left in the daily job
that could post ServiceRequests after the SOF read.
"""

import pytest
from dagster import AssetKey
from DSA.FHIR.ServiceRequest import all_assets as servicerequest_assets
from DSA.FHIR.SqlOnFhir.ServiceRequest_dfm import (
    sof_service_request_dfm,
    sof_service_request_supplementary_code_dfm,
)
from DSO.load.sync_fhir import all_fhir_dso_sync_dfm_assets
from tests.utils.asset_graph_helpers import (
    DFM_PRODUCER_PREFIXES,
    DSO_SYNC_PREFIXES,
    SOF_PREFIXES,
    assert_deps,
)

# Both ServiceRequest producers must post before the SOF view reads.
_SOF_PRODUCERS = {
    "fhir_sof_infrastructure",
    "fhir_server_service_request_dfm",
    "fhir_server_rehabilitation_plan_dfm",
}


@pytest.mark.unit
class TestServiceRequestPipelineRegistration:
    """Validate ServiceRequest DFM wiring + SOF config/view contracts."""

    def test_service_request_dfm_depends_on_archive_and_upstreams(self):
        key = AssetKey.from_user_string("fhir_server_service_request_dfm")
        asset = next(
            a
            for a in servicerequest_assets
            if next(iter(a.keys)).to_user_string() == key.to_user_string()
        )
        assert_deps(
            asset,
            "fhir_server_service_request_dfm",
            # cm_shak_to_sor owns conceptmap.SHAKToSOR, which the RIS requester is read from.
            allowed_prefixes=(*DFM_PRODUCER_PREFIXES, "cm_shak_to_sor"),
            required={
                "cm_shak_to_sor",
                "arc_henvisning_ifdb",
                "arc_henvisning_historik_ifdb",
                "arc_referralinformation_ifdb",
                "arc_ris_ydelse_ifdb",
                "fhir_server_patient_dfm",
                "fhir_server_encounter_dfm",
                "fhir_server_eoc_dfm",
            },
        )

    def test_sof_service_request_depends_on_both_dfm_producers(self):
        assert_deps(
            sof_service_request_dfm,
            "sof_service_request_dfm",
            allowed_prefixes=SOF_PREFIXES,
            required=_SOF_PRODUCERS,
        )

    def test_sof_service_request_supplementary_code_follows_its_parent(self):
        # The child view is derived from the parent's resources, so it follows
        # the parent SOF asset (Condition/Procedure child pattern) — the
        # producer edges are transitive through the parent.
        assert_deps(
            sof_service_request_supplementary_code_dfm,
            "sof_service_request_supplementary_code_dfm",
            allowed_prefixes=SOF_PREFIXES,
            required={"fhir_sof_infrastructure", "sof_service_request_dfm"},
        )

    def test_dso_sync_service_request_follows_the_dfm_sof_assets(self):
        by_name = {next(iter(a.keys)).to_user_string(): a for a in all_fhir_dso_sync_dfm_assets}
        for sof_name in ("service_request", "service_request_supplementary_code"):
            dso_name = f"dso_sync_fhir_{sof_name}_dfm"
            assert dso_name in by_name, f"Missing DFM DSO sync asset: {dso_name}"
            required = {
                f"sof_{sof_name}_dfm",
                # Gates the MERGE on the DSO fhir.* tables + their migrations,
                # so it never runs against a stale target schema/PK.
                "dso_infra_fhir",
            }
            if sof_name == "service_request":
                required.add("fhir_dw_keys_service_request")
            assert_deps(
                by_name[dso_name],
                dso_name,
                allowed_prefixes=DSO_SYNC_PREFIXES,
                required=required,
            )

    def test_fetch_columns_are_subset_of_archive_columns(self):
        """The local lookup column lists must stay a subset of the arc-table
        columns — the drift guard the deleted DSI extract test used to be."""
        from DSA.FHIR.ServiceRequest.ServiceRequest_IFDB_dfm import (
            _HISTORY_FETCH_COLUMNS,
            _REFINFO_FETCH_COLUMNS,
        )
        from DSI.oracle.ifdb_extract import (
            HENVISNING_HISTORIK_COLUMNS,
            REFERRALINFORMATION_COLUMNS,
        )

        assert set(_HISTORY_FETCH_COLUMNS) <= set(HENVISNING_HISTORIK_COLUMNS)
        assert set(_REFINFO_FETCH_COLUMNS) <= set(REFERRALINFORMATION_COLUMNS)


def test_history_extract_uses_changed_parent_instead_of_backdated_decision():
    from core.dfm_config import RunModeConfig
    from DSI.oracle.ifdb_extract import HENVISNING_HISTORIK_EXTRACT_CONFIG, build_oracle_where

    cfg = HENVISNING_HISTORIK_EXTRACT_CONFIG
    where = build_oracle_where(RunModeConfig(), "2026-01-01 00:00:00", cfg, "2026-01-02 00:00:00")
    assert "h.OPDATERET_TID >" in where
    assert "h.OPDATERET_TID <=" in where
    assert "BESLUT_TIDSPUNKT" not in where
    assert "h.OBJEKT_ID = hist.HENVISNING_ID" in cfg.select_from_expr
    assert build_oracle_where(RunModeConfig(mode="full_load"), "2026-01-01", cfg) is None
