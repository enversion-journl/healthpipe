# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Borger keys on the DWH tables: run contract and wiring."""

import re
from contextlib import nullcontext
from unittest.mock import MagicMock

import dagster as dg
import DSA.SQL.borger_keys.factory as factory_module
import pytest
from core.dfm_config import RunModeConfig
from dagster import AssetKey
from dagster._core.storage.dagster_run import FINISHED_STATUSES
from definitions import defs, postfixed_sensors
from DSA.SQL.borger_keys.config import BORGER_KEYS_CONFIG
from DSA.SQL.borger_keys.engine import BorgerKeysConfig, computed_apply_sql, run_borger_keys

pytestmark = pytest.mark.unit

CFG = BorgerKeysConfig(schema="fct", table="Kontakt", writer_asset="fct_Kontakt")


class _RecordingCursor:
    """Answers the primary-key lookup, a candidate count of 0 and the watermark."""

    def __init__(self, primary_key: list[str]) -> None:
        self.calls: list[tuple[str, object]] = []
        self._primary_key = primary_key
        self._row: tuple | None = None

    def execute(self, sql: str, params: object = None) -> None:
        self.calls.append((sql, params))
        if "is_primary_key" in sql:
            self._row = None
        elif "COUNT_BIG" in sql:
            self._row = (0,)
        else:
            self._row = ("2026-11-18 06:00:00",)

    def fetchall(self) -> list[tuple[str]]:
        return [(c,) for c in self._primary_key]

    def fetchone(self) -> tuple | None:
        return self._row


def test_delta_binds_each_checkpoint_to_its_own_source() -> None:
    """Swapped, the dim.Borger clock filters the table's rows and borger changes are skipped."""
    checkpoints = {CFG.checkpoint_borger: "borger", CFG.checkpoint_table: "table"}
    cursor = _RecordingCursor(["dw_ek_Kontakt"])
    run_borger_keys(cursor, MagicMock(), CFG, full=False, checkpoints=checkpoints, log=MagicMock())
    sql, params = next(call for call in cursor.calls if "INSERT INTO #candidates" in call[0])
    parts = sql.split("UNION")
    assert [part.count("?") for part in parts] == [1, 1]
    bound = dict(zip(params, parts, strict=True))
    assert "[dim].[Borger]" not in bound["table"]
    assert re.search(r"FROM \[dim\]\.\[Borger\][^?]*dw_timestamp_update >= \?", bound["borger"])


@pytest.mark.parametrize(
    ("writer_status", "materializes"),
    [("failed", False), ("abandoned", False), ("running", False), ("success", True), (None, True)],
)
def test_only_a_successful_or_absent_writer_run_lets_the_asset_materialize(
    monkeypatch: pytest.MonkeyPatch, writer_status: str | None, materializes: bool
) -> None:
    """Materialized after a failed writer, the DSO sync sends that writer's committed rows on."""
    dfm = MagicMock()
    dfm.start_dfm_run.return_value = MagicMock(log_id=1, checkpoint=None)
    dfm.get_checkpoint.return_value = None
    dfm.last_run_status.return_value = writer_status
    monkeypatch.setattr(factory_module, "DfmManager", lambda *a, **k: dfm)
    monkeypatch.setattr(factory_module, "application_lock", lambda *a, **k: nullcontext())
    writes = []

    def _run_borger_keys(*args, **kwargs):
        writes.append(kwargs)
        return {
            "table_watermark": None,
            "rows_written": 0,
            "primary_key": "dw_ek_Kontakt",
            "candidates": 0,
            "batches": 0,
            "distribution": None,
        }

    monkeypatch.setattr(factory_module, "run_borger_keys", _run_borger_keys)
    asset = factory_module.create_borger_keys_asset(CFG)

    results = list(asset(dg.build_asset_context(), RunModeConfig(), MagicMock()))

    assert bool(results) is materializes
    assert bool(writes) is materializes
    dfm.last_run_status.assert_called_once_with(CFG.schema, CFG.table)
    dfm.complete_dfm_run.assert_called_once()


def test_a_negative_dw_ek_borger_is_carried_over_not_looked_up() -> None:
    """Looked up, a row without a time would turn 'not applicable' (-2) into 'unknown' (-1)."""
    sql = computed_apply_sql(CFG, "f")
    assert re.search(
        r"WHEN\s+f\.\[dw_ek_Borger\]\s*<\s*0\s+THEN\s+f\.\[dw_ek_Borger\]", sql, re.IGNORECASE
    )


def _jobs_selecting(key: AssetKey) -> list[str]:
    return [
        job.name
        for job in defs.get_repository_def().get_all_jobs()
        if key in job.asset_layer.selected_asset_keys and not job.name.startswith("__ASSET_JOB")
    ]


def _publish_jobs(cfg: BorgerKeysConfig) -> list[str]:
    """The jobs besides dwh_borger_keys_job that run the table's writer and its borger-key asset."""
    writer = AssetKey.from_user_string(cfg.writer_asset)
    return [
        j
        for j in _jobs_selecting(AssetKey.from_user_string(cfg.asset_name))
        if not j.startswith("dwh_borger_keys_job")
        and writer in defs.get_repository_def().get_job(j).asset_layer.selected_asset_keys
    ]


@pytest.mark.parametrize("name", sorted(BORGER_KEYS_CONFIG))
def test_changed_rows_get_the_keys_before_the_dso_sync_in_the_publish_job(name: str) -> None:
    """Without the sync edge DSO gets a stale key, and outside the publish job a changed row
    waits a night."""
    cfg = BORGER_KEYS_CONFIG[name]
    graph = defs.resolve_asset_graph()
    keys = AssetKey.from_user_string(cfg.asset_name)
    node = graph.get(keys)
    assert AssetKey.from_user_string(cfg.writer_asset) in node.parent_keys
    syncs = [k for k in node.child_keys if k.to_user_string().startswith("dso_sync_")]
    assert syncs, f"no DSO sync waits for {cfg.asset_name}"
    selecting = _jobs_selecting(keys)
    nightly = [j for j in selecting if j.startswith("dwh_borger_keys_job")]
    assert nightly and _publish_jobs(cfg), selecting


@pytest.mark.parametrize("status", FINISHED_STATUSES, ids=lambda status: status.value)
@pytest.mark.parametrize("name", sorted(BORGER_KEYS_CONFIG))
def test_every_end_of_the_borger_keys_job_requests_the_publish_job(name: str, status) -> None:
    """A publish sensor on another job lets the publish write the table while
    dwh_borger_keys_job does, and a status without a sensor leaves the night unpublished. The
    monitored job is not exposed on the definition, so this reads the description the sensor
    factory builds from ``monitored_job.name``."""
    publish = _publish_jobs(BORGER_KEYS_CONFIG[name])
    assert publish, f"no publish job runs {name}"
    for job in publish:
        sensors = [
            sensor
            for sensor in postfixed_sensors
            if [t.job_name for t in sensor.targets] == [job]
            and f"On dwh_borger_keys_job {status.value}:" in (sensor.description or "")
        ]
        assert len(sensors) == 1, job
