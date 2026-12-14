# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The DFM row that decides whether the FHIR builders parse XML or read the archive."""

from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import dagster as dg
import pytest
from core.dfm_config import RunModeConfig
from core.dfm_manager import SCHEMA_TO_TARGET_TYPE
from DSA.FHIR.Aktivitetsresultat import orchestrator
from DSA.FHIR.utils.ifdb import ris_ydelse_archive, xml_parsing_workers
from DSA.FHIR.utils.ifdb.xml_archive_guard import capped_read_bound
from DSI.oracle import ifdb_xml_read_switch_asset as source_mod
from DSI.oracle.ifdb_xml import (
    aktivitetsresultat_codec,
    read_switch,
    ris_ydelse_codec,
    unpack_runner,
)
from schedules import ifdb_xml_history_schedules as history_schedules

pytestmark = pytest.mark.unit

_FAMILY = read_switch.AKTIVITETSRESULTAT
_XML = "<Afdelingsydelsesresultat><Element><Navn>A</Navn></Element></Afdelingsydelsesresultat>"


class _Dfm:
    def __init__(self, **state: str) -> None:
        self.state: dict[tuple[str, str], str] = {
            ("staging", table): value for table, value in state.items()
        }

    def get_checkpoint(self, _schema: str, table: str, *, scope: str = "staging") -> str | None:
        return self.state.get((scope, table))

    def set_checkpoint(self, _schema: str, table: str, *, value: str, mode: str, scope: str):
        self.state[(scope, table)] = value
        self.state[(scope, f"{table}:mode")] = mode


def _complete(family: str = _FAMILY) -> dict[str, str]:
    return {
        family: "2026-11-20 00:00:00",
        f"{family}_history_end": "2026-01-01 00:00:00",
        f"{family}_history": "2026-01-01 00:00:00",
    }


@pytest.mark.parametrize(("value", "expected"), [(None, False), ("0", False), ("1", True)])
def test_only_the_archive_value_reads_the_archive(value, expected):
    dfm = _Dfm()
    if value is not None:
        dfm.state[(read_switch.READ_SCOPE, _FAMILY)] = value
    assert read_switch.reads_archive(dfm, _FAMILY) is expected


def test_the_switch_goes_both_ways_and_names_its_mode():
    dfm = _Dfm()
    read_switch.set_read_source(dfm, _FAMILY, archive=True)
    assert read_switch.reads_archive(dfm, _FAMILY) is True
    assert dfm.state[(read_switch.READ_SCOPE, f"{_FAMILY}:mode")] == "archive"
    read_switch.set_read_source(dfm, _FAMILY, archive=False)
    assert read_switch.reads_archive(dfm, _FAMILY) is False
    assert dfm.state[(read_switch.READ_SCOPE, f"{_FAMILY}:mode")] == "parse"


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ({}, False),
        ({_FAMILY: "2026-11-20 00:00:00"}, True),
        (_complete(), True),
        ({**_complete(), f"{_FAMILY}_history": "2025-12-01 00:00:00"}, False),
        ({_FAMILY: "2026-11-20 00:00:00", f"{_FAMILY}_history_end": "2026-01-01"}, False),
    ],
)
def test_history_must_reach_its_end(state, expected):
    assert read_switch.history_is_unpacked(_Dfm(**state), _FAMILY) is expected


def _run_source(monkeypatch, dfm: _Dfm, *, backlog: int = 0, **config: str) -> Any:
    monkeypatch.setattr(source_mod, "DfmManager", lambda *_a, **_k: dfm)
    monkeypatch.setattr(source_mod, "delta_backlog", lambda *_a: backlog)
    compute = source_mod.ifdb_xml_read_source.op.compute_fn
    function = getattr(compute, "decorated_fn", compute)
    context = SimpleNamespace(log=SimpleNamespace(info=lambda *_a: None))
    return function(context, source_mod.IfdbXmlReadSourceConfig(**config), None)


def test_archive_is_refused_until_every_chosen_history_is_unpacked(monkeypatch):
    dfm = _Dfm(**_complete())
    with pytest.raises(dg.Failure, match=read_switch.RIS_YDELSE):
        _run_source(monkeypatch, dfm, source="archive")
    assert not read_switch.reads_archive(dfm, _FAMILY)


def test_one_family_can_be_switched_alone_and_back(monkeypatch):
    dfm = _Dfm(**_complete())
    _run_source(monkeypatch, dfm, family="aktivitetsresultat", source="archive")
    assert read_switch.reads_archive(dfm, _FAMILY)
    assert not read_switch.reads_archive(dfm, read_switch.RIS_YDELSE)
    _run_source(monkeypatch, dfm, family="aktivitetsresultat", source="parse")
    assert not read_switch.reads_archive(dfm, _FAMILY)


def test_the_switch_asset_is_in_no_scheduled_group():
    assert source_mod.ifdb_xml_read_source.group_names_by_key[
        dg.AssetKey("ifdb_xml_read_source")
    ] not in ("ifdb_archive", "ifdb_xml_history")


def _chain(
    monkeypatch,
    *,
    archive: bool,
    config: RunModeConfig,
    fail: bool = False,
    job_name: str = "ifdb_dfm_daily_job",
    tags: dict[str, str] | None = None,
):
    dfm = _Dfm()
    if archive:
        dfm.state[(read_switch.READ_SCOPE, _FAMILY)] = "1"
    monkeypatch.setattr(unpack_runner, "DfmManager", lambda *_a, **_k: dfm)
    seen: list[tuple[RunModeConfig, int | None]] = []

    def _run(effective: RunModeConfig, budget: int | None) -> dg.MaterializeResult:
        seen.append((effective, budget))
        if fail:
            raise RuntimeError("deadlock")
        return dg.MaterializeResult()

    context = SimpleNamespace(
        log=SimpleNamespace(error=lambda *_a: None, info=lambda *_a: None),
        run=SimpleNamespace(job_name=job_name, tags=tags or {}),
    )
    return unpack_runner.run_chain_unpack(context, None, config, _FAMILY, _run), seen


_PERIOD = {"mode": "period", "date_from": "2026-01-01", "date_to": "2026-01-31"}
_FULL_LOAD_TAGS = {"dagster/orchestrator": "ifdb_fhir_fuldload"}


def test_on_parse_the_full_loads_period_does_no_work(monkeypatch):
    result, seen = _chain(
        monkeypatch,
        archive=False,
        config=RunModeConfig(**_PERIOD),
        job_name="__ASSET_JOB",
        tags=_FULL_LOAD_TAGS,
    )
    assert seen == [] and result.metadata["skipped"].value is True


def test_on_parse_a_daily_delta_stops_at_its_budget(monkeypatch):
    _, seen = _chain(monkeypatch, archive=False, config=RunModeConfig(mode="delta"))
    assert seen[0][1] == unpack_runner.PARSE_CHAIN_MAX_PARENTS


def test_a_period_started_by_hand_does_what_it_was_asked(monkeypatch):
    _, seen = _chain(
        monkeypatch, archive=False, config=RunModeConfig(**_PERIOD), job_name="__ASSET_JOB"
    )
    assert seen[0][0].mode == "period" and seen[0][1] is None


def test_on_archive_the_full_loads_period_unpacks_as_a_delta_without_budget(monkeypatch):
    _, seen = _chain(
        monkeypatch,
        archive=True,
        config=RunModeConfig(**_PERIOD),
        job_name="__ASSET_JOB",
        tags=_FULL_LOAD_TAGS,
    )
    assert seen[0][0].mode == "delta" and seen[0][0].should_advance_checkpoint is True
    assert seen[0][1] is None


def test_on_parse_a_failed_chain_unpack_does_not_stop_the_builders(monkeypatch):
    result, _ = _chain(monkeypatch, archive=False, config=RunModeConfig(mode="delta"), fail=True)
    assert result.metadata["unpack_failed"].value is True


@pytest.mark.parametrize(
    ("archive", "job_name"), [(True, "ifdb_dfm_daily_job"), (False, "__ASSET_JOB")]
)
def test_a_failure_stops_the_run_when_it_matters(monkeypatch, archive, job_name):
    with pytest.raises(RuntimeError, match="deadlock"):
        _chain(
            monkeypatch,
            archive=archive,
            config=RunModeConfig(mode="delta"),
            fail=True,
            job_name=job_name,
        )


def test_an_unpack_run_is_not_an_archive_merge_for_the_readers():
    assert read_switch.DFM_SCHEMA != "arc"
    assert SCHEMA_TO_TARGET_TYPE[read_switch.DFM_SCHEMA] != SCHEMA_TO_TARGET_TYPE["arc"]


def test_a_launch_without_a_source_is_refused():
    with pytest.raises(Exception, match="source"):
        source_mod.IfdbXmlReadSourceConfig()


@pytest.mark.parametrize(
    ("started", "bound", "current", "expected"),
    [
        ("2026-01-09 00:00:00", None, "2026-01-05 00:00:00", None),
        (
            "2026-01-09 00:00:00",
            "2026-01-04 00:00:00",
            "2026-01-05 00:00:00",
            "2026-01-05 00:00:00",
        ),
        (
            "2026-01-09 00:00:00",
            "2026-01-06 00:00:00",
            "2026-01-05 00:00:00",
            "2026-01-06 00:00:00",
        ),
    ],
)
def test_a_readers_checkpoint_never_moves_back(started, bound, current, expected):
    assert capped_read_bound(started, bound, current) == expected


def test_on_parse_the_chunk_never_touches_the_archive(monkeypatch):
    def _no_archive(*_a: Any, **_k: Any) -> None:
        raise AssertionError("the archive must not be read on parse")

    monkeypatch.setattr(orchestrator, "load_parsed_rows_and_derivations_from_archive", _no_archive)
    monkeypatch.setattr(orchestrator, "_sfi_mode_enabled", lambda: True)
    parsed: list[Any] = []

    def _parse(rows, _logger):
        parsed.extend(rows)
        raise StopIteration

    monkeypatch.setattr(orchestrator, "_parse_xml_lossless_for_rows", _parse)
    with pytest.raises(StopIteration):
        orchestrator._transform_chunk(
            chunk=[{"OBJEKT_ID": "1"}],
            context=None,
            fhir_database=None,
            resolved=None,
            udf_lookup={},
            speciale_lookup={},
            routing_resolver=None,
            routing_decisions=[],
            sfi_catalog_sink=None,
            questionnaires_by_id={},
            dirty_questionnaire_ids=[],
            unified_sfi_outputs=True,
            mssql_target_staging=None,
            logger=None,
        )
    assert parsed == [{"OBJEKT_ID": "1"}]


class _Conn:
    def __enter__(self) -> object:
        return object()

    def __exit__(self, *_exc: Any) -> bool:
        return False


_MSSQL = SimpleNamespace(get_connection=lambda: _Conn())
_TS = "2026-11-20 00:00:00"


def test_a_not_stored_aktivitetsresultat_is_parsed_like_the_inline_path(monkeypatch):
    row = {"OBJEKT_ID": "1", "XML": _XML, "MODELLERINGSNAVN": "M", "dw_timestamp_update": _TS}
    header = aktivitetsresultat_codec.not_stored_header("1")
    header["SRC_DW_TIMESTAMP_UPDATE"] = _TS
    monkeypatch.setattr(aktivitetsresultat_codec, "load_unpacked", lambda *_a: {"1": (header, [])})
    expected = xml_parsing_workers._parse_xml_lossless_for_rows([row], MagicMock())

    parsed, kontekst, _derived, errors = (
        xml_parsing_workers.load_parsed_rows_and_derivations_from_archive(
            [row], _MSSQL, MagicMock()
        )
    )

    assert (parsed, kontekst, errors) == expected


def test_a_not_stored_ris_row_is_answered_by_the_parser(monkeypatch):
    row = {"OBJEKT_ID": "1", "XML": "<x/>", "dw_timestamp_update": _TS}
    header = ris_ydelse_codec.not_stored_header("1")
    header["SRC_DW_TIMESTAMP_UPDATE"] = _TS
    monkeypatch.setattr(ris_ydelse_codec, "load_unpacked", lambda *_a: {"1": (header, [], [])})

    records = ris_ydelse_archive.load_ris_xml_from_archive([row], _MSSQL)

    assert records == [ris_ydelse_codec.InlineRisYdelseXml("<x/>")]


def test_archive_is_refused_while_the_daily_unpack_is_behind(monkeypatch):
    dfm = _Dfm(**_complete())
    with pytest.raises(dg.Failure, match="behind"):
        _run_source(
            monkeypatch,
            dfm,
            backlog=unpack_runner.PARSE_CHAIN_MAX_PARENTS + 1,
            family="aktivitetsresultat",
            source="archive",
        )
    assert not read_switch.reads_archive(dfm, _FAMILY)


def test_archive_is_allowed_with_a_backlog_one_chain_run_can_take(monkeypatch):
    dfm = _Dfm(**_complete())
    _run_source(
        monkeypatch,
        dfm,
        backlog=unpack_runner.PARSE_CHAIN_MAX_PARENTS,
        family="aktivitetsresultat",
        source="archive",
    )
    assert read_switch.reads_archive(dfm, _FAMILY)


def test_going_back_to_parse_does_not_depend_on_the_backlog(monkeypatch):
    dfm = _Dfm(**_complete())
    read_switch.set_read_source(dfm, _FAMILY, archive=True)
    _run_source(
        monkeypatch,
        dfm,
        backlog=unpack_runner.PARSE_CHAIN_MAX_PARENTS + 1,
        family="aktivitetsresultat",
        source="parse",
    )
    assert not read_switch.reads_archive(dfm, _FAMILY)


def test_the_backlog_query_is_bounded_and_on_the_parents_watermark():
    seen: list[tuple[str, tuple]] = []

    class _Cursor:
        def execute(self, sql: str, params: tuple) -> None:
            seen.append((sql, params))

        def fetchone(self) -> tuple[int]:
            return (7,)

        def close(self) -> None:
            pass

    class _Ctx:
        def __enter__(self) -> Any:
            return SimpleNamespace(cursor=_Cursor)

        def __exit__(self, *_exc: Any) -> bool:
            return False

    mssql = SimpleNamespace(get_connection=_Ctx)
    assert source_mod.delta_backlog(mssql, read_switch.RIS_YDELSE, _TS, 10) == 7
    sql, params = seen[0]
    assert "TOP (11)" in sql and "[arc].[ifdb_ris_ydelse]" in sql
    assert "[dw_timestamp_update] > ?" in sql and params == (_TS,)


def _instance_with(*runs: Any) -> Any:
    return SimpleNamespace(get_runs=lambda filters: list(runs))


@pytest.mark.parametrize(
    ("job_name", "tags"),
    [
        ("ifdb_fhir_fuldload_job", {}),
        ("ifdb_fhir_fuldload_job_feature_x", {}),
        ("__ASSET_JOB", {"dagster/orchestrator": "ifdb_fhir_fuldload"}),
    ],
)
def test_a_full_load_in_any_location_is_found(job_name, tags):
    run = SimpleNamespace(run_id="r1", job_name=job_name, tags=tags)
    assert history_schedules.full_load_in_progress(_instance_with(run)) == "r1"


def test_other_runs_are_not_a_full_load():
    run = SimpleNamespace(run_id="r1", job_name="ifdb_dfm_daily_job", tags={})
    assert history_schedules.full_load_in_progress(_instance_with(run)) is None


@pytest.mark.parametrize(("active", "expected"), [("r1", dg.SkipReason), (None, dg.RunRequest)])
def test_the_history_schedule_skips_during_a_full_load(monkeypatch, active, expected):
    monkeypatch.setattr(history_schedules, "full_load_in_progress", lambda _instance: active)
    instance = SimpleNamespace(get_runs=lambda filters: [])
    assert isinstance(history_schedules.history_tick(instance), expected)


def test_the_history_schedule_stays_stopped_by_default():
    schedule = history_schedules.ifdb_xml_history_schedule
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
