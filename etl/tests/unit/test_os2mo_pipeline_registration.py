# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Registration/contract tests for the OS2mo (Magenta) integration.

Pure asset-graph validation — no live OS2mo, no database. What is guarded here
is the wiring that silently breaks: that each delivery hangs off a freshly built
codesystem, that each upload sends its own export, and that the read-back waits
for its archive table to exist.
"""

import pytest
from dagster import AssetKey
from definitions import defs
from DSI.os2mo.org_unit import arc_os2mo_org_unit
from DSO.export.os2mo.codesystem_assets import (
    OS2moUploadConfig,
    export_asset_name,
    upload_asset_name,
)
from DSO.export.os2mo.codesystems import CODESYSTEM_EXPORTS
from jobs.os2mo_jobs import os2mo_codesystem_export_job
from sensors.os2mo_delivery_sensor import SENSOR_NAME, delivery_run_config

pytestmark = pytest.mark.unit


ALL_EXPORT_ASSETS = [
    name
    for spec in CODESYSTEM_EXPORTS
    for name in (export_asset_name(spec), upload_asset_name(spec))
]


def _deps(name: str) -> set[AssetKey]:
    graph = defs.resolve_asset_graph()
    return set(graph.get(AssetKey.from_user_string(name)).parent_keys)


def _keys(*names: str) -> set[AssetKey]:
    return {AssetKey.from_user_string(name) for name in names}


def test_spec_names_and_prefixes_are_unique():
    names = [spec.name for spec in CODESYSTEM_EXPORTS]
    prefixes = [spec.asset_prefix for spec in CODESYSTEM_EXPORTS]
    assert len(names) == len(set(names))
    assert len(prefixes) == len(set(prefixes))


class TestAssetWiring:
    @pytest.mark.parametrize("spec", CODESYSTEM_EXPORTS, ids=lambda s: s.name)
    def test_each_export_is_built_from_a_fresh_codesystem(self, spec):
        deps = {k.to_user_string() for k in _deps(export_asset_name(spec))}
        assert {f"cs_{spec.asset_prefix}", "staging_infra_export"} <= deps
        assert all(d.startswith(("cs_", "arc_")) or d == "staging_infra_export" for d in deps)

    @pytest.mark.parametrize("spec", CODESYSTEM_EXPORTS, ids=lambda s: s.name)
    def test_each_upload_consumes_its_own_export(self, spec):
        assert _deps(upload_asset_name(spec)) == _keys(export_asset_name(spec))

    def test_the_archive_waits_for_the_extract_and_its_table(self):
        key = AssetKey.from_user_string("arc_os2mo_org_unit")
        assert arc_os2mo_org_unit.asset_deps[key] == _keys(
            "ext_os2mo_org_unit", "staging_infra_source_os2mo"
        )


class TestJobAndSensor:
    def test_the_job_covers_every_codesystem_and_the_read_back(self):
        selected = os2mo_codesystem_export_job.selection.resolve(defs.resolve_asset_graph())
        assert _keys(*ALL_EXPORT_ASSETS, "ext_os2mo_org_unit", "arc_os2mo_org_unit") <= selected

    def test_the_sensor_waits_for_the_codesystem_rebuild(self):
        """The monitored job is not exposed on the definition, so this pins the
        description the factory builds from ``codesystem_job.name``."""
        sensor = next(s for s in defs.sensors if s.name.startswith(SENSOR_NAME))
        assert "organisation_cs_job SUCCESS" in sensor.description
        assert [job.name for job in sensor.jobs] == ["os2mo_codesystem_export_job"]

    def test_the_run_config_addresses_the_job_it_requests(self):
        """A key naming no op, or no config field, would only fail at run time."""
        job = defs.get_job_def("os2mo_codesystem_export_job")
        ops = delivery_run_config()["ops"]

        assert set(ops) <= {node.name for node in job.graph.nodes}
        for op_config in ops.values():
            assert set(op_config["config"]) <= set(OS2moUploadConfig.model_fields)
