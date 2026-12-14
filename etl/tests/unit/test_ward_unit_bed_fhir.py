# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for IFDB senge/kapacitet FHIR transforms and grain protection.

Pins behaviour that would silently break fhir.Observation, fhir.Location or
fhir.Encounter_Location if the new resources leaked into the existing views.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta

import pytest
from core.dfm_config import RunModeConfig
from dagster import AssetKey
from DSA.FHIR.Encounter import Encounter_IFDB_dfm
from DSA.FHIR.Encounter.Encounter_IFDB_dfm import (
    CHILD_AFFECTED_ENCOUNTER_TABLES,
    CHILD_DELTA_WATERMARK_SUBJECT,
    _build_encounter_query,
    _child_watermark_mode,
    _fetch_absence_data_for_batch,
    _fetch_bed_space_data_for_batch,
    _fetch_location_data_for_batch,
    _skal_rykke_child_vandmaerke,
    _transform_encounters_to_fhir,
    fhir_server_encounter_dfm,
)
from DSA.FHIR.Location.Location_IFDB_Bed_dfm import (
    _transform_beds_to_fhir,
    fhir_server_location_bed_dfm,
)
from DSA.FHIR.Location.Location_IFDB_WardUnit_dfm import (
    _transform_ward_unit_to_fhir,
    fhir_server_location_ward_unit_dfm,
)
from DSA.FHIR.Observation.Observation_IFDB_WardUnitCapacity_dfm import (
    UNRESOLVED_SUBJECT_MAX_AGE,
    _filter_unresolved_subjects,
    _transform_capacity_to_fhir,
    _UnresolvedSubjects,
    fhir_server_observation_ward_unit_capacity_dfm,
)
from DSA.FHIR.SqlOnFhir.WardUnitBed_dfm import (
    sof_bed_dfm,
    sof_encounter_absence_dfm,
    sof_encounter_bed_space_dfm,
    sof_ward_unit_capacity_dfm,
    sof_ward_unit_dfm,
)
from DSA.FHIR.utils.ifdb.ward_unit_bed import (
    CODE_LOCATION_PHYSICAL_TYPE_BED,
    KAPACITET_TYPE_DISPONIBLE,
    admenhed_dictionary_sql,
    build_absence_extension,
    build_admenhed_extension,
    build_capacity_identifier_value,
    fold_latest_bed_rows,
    parse_antal,
)
from DSA.FHIR.utils.sql_on_fhir.sof_utils import SOF_RESOURCE_CONFIGS, VIEW_DEFINITIONS_DIR
from tests.utils.asset_graph_helpers import (
    DFM_PRODUCER_PREFIXES,
    SOF_PREFIXES,
    assert_deps,
)
from utils.fhir.fhir_extensions import (
    EXTENSION_BED_SPACE_WARD_UNIT_CODE,
    EXTENSION_ENCOUNTER_ABSENCE,
    EXTENSION_SENGEENHED_ADMENHED,
)
from utils.fhir.identifier_systems import (
    CODE_OBSERVATION_CATEGORY_BED_CAPACITY,
    SYSTEM_IFDB_BED,
    SYSTEM_IFDB_SENGEENHED,
    SYSTEM_IFDB_SENGEENHED_KAPACITET,
    SYSTEM_IFDB_SFI,
    SYSTEM_RSD_OBSERVATION_CATEGORY,
    SYSTEM_RSD_WARD_UNIT_CAPACITY_TYPE,
    SYSTEM_SKS,
    SYSTEM_SOR,
)
from utils.fhir.index_config import IDENTIFIER_UNIQUE_INDEX_SPECS

pytestmark = pytest.mark.unit


class _Log:
    def __init__(self) -> None:
        self.warnings: list[str] = []
        self.infos: list[str] = []

    def warning(self, msg: str, *args: object, **kwargs: object) -> None:
        self.warnings.append(str(msg))

    def info(self, msg: str, *args: object, **kwargs: object) -> None:
        self.infos.append(str(msg))


class _Ctx:
    def __init__(self) -> None:
        self.log = _Log()


class _FakeCursor:
    def __init__(self, columns: tuple[str, ...], rows: list[tuple]) -> None:
        self.description = [(c,) for c in columns]
        self._rows = rows
        self.executed: list[tuple[str, list]] = []

    def execute(self, sql: str, params: object = None) -> None:
        self.executed.append((sql, list(params or [])))

    def fetchall(self) -> list[tuple]:
        return self._rows

    def close(self) -> None:
        return None


class _FakeConn:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def __enter__(self) -> _FakeConn:
        return self

    def __exit__(self, *exc: object) -> bool:
        return False


class _FakeMssql:
    """Staging resource that records each query and serves the same rows to all of them."""

    def __init__(self, columns: tuple[str, ...], rows: list[tuple]) -> None:
        self.cursor = _FakeCursor(columns, rows)

    def get_connection(self) -> _FakeConn:
        return _FakeConn(self.cursor)


def _load_view(name: str) -> dict:
    with open(VIEW_DEFINITIONS_DIR / f"{name}.json", encoding="utf-8") as handle:
        return json.load(handle)


def _where_paths(view: dict) -> list[str]:
    return [item.get("path", "") for item in view.get("where", [])]


# ---------------------------------------------------------------------------
# Grain protection — red if anyone removes where[] / the bd exclusion
# ---------------------------------------------------------------------------


class TestGrainProtection:
    def test_observation_view_excludes_kapacitet_only(self) -> None:
        """The filter must subtract capacity, never whitelist a code system.

        Only the SFI datapoints carry urn:dk:ifdb:sfi. The root
        AKTIVITETSRESULTAT observation is emitted losslessly with SKS codings
        alone, so a whitelist on the SFI system silently drops every one of
        them out of fhir.Observation.
        """
        paths = _where_paths(_load_view("observation_view"))
        assert paths, "observation_view must keep a filter that subtracts capacity"
        assert all(
            SYSTEM_RSD_WARD_UNIT_CAPACITY_TYPE in path and path.endswith("exists().not()")
            for path in paths
        ), paths
        assert SYSTEM_IFDB_SFI not in "".join(paths), paths
        assert SYSTEM_SKS not in "".join(paths), paths

    def test_location_view_whitelists_sor(self) -> None:
        paths = _where_paths(_load_view("location_view"))
        assert any(SYSTEM_SOR in path and "exists()" in path for path in paths), paths
        text = json.dumps(_load_view("location_view"))
        assert SYSTEM_IFDB_SENGEENHED not in text
        assert SYSTEM_IFDB_BED not in text

    def test_encounter_location_view_excludes_bd(self) -> None:
        view = _load_view("encounter_location_view")
        foreach = [block.get("forEach") for block in view["select"]]
        assert any(
            item and "physicalType.coding.where(code='bd').exists().not()" in item
            for item in foreach
        ), foreach

    def test_kapacitet_view_excludes_sfi(self) -> None:
        view = _load_view("ward_unit_capacity_view")
        paths = _where_paths(view)
        assert any(SYSTEM_RSD_WARD_UNIT_CAPACITY_TYPE in path for path in paths)
        assert SYSTEM_IFDB_SFI not in json.dumps(view)

    def test_sengeenhed_and_bed_views_use_own_identifier_systems(self) -> None:
        sengeenhed = _load_view("ward_unit_view")
        bed = _load_view("bed_view")
        assert any(SYSTEM_IFDB_SENGEENHED in path for path in _where_paths(sengeenhed))
        assert any(SYSTEM_IFDB_BED in path for path in _where_paths(bed))
        assert SYSTEM_SOR not in "".join(_where_paths(sengeenhed))
        assert SYSTEM_SOR not in "".join(_where_paths(bed))

    def test_encounter_bed_space_view_selects_bd_only(self) -> None:
        view = _load_view("encounter_bed_space_view")
        foreach = [block.get("forEach") for block in view["select"]]
        assert any(
            item and "physicalType.coding.where(code='bd').exists()" in item for item in foreach
        ), foreach


# ---------------------------------------------------------------------------
# Transform contracts
# ---------------------------------------------------------------------------


class TestKapacitetTransform:

    @pytest.mark.parametrize("fra", ["2025-01-15T08:30:00", "15JAN2025:08:30:00"])
    def test_identifier_format_is_pinned(self, fra: str) -> None:
        """The full string, not a prefix.

        Every capacity resource's identity is this value. It used to be built
        from str(datetime) — a space instead of a T — so a later "cleanup" of
        the formatting would have minted new identifiers for rows that already
        exist and left the unique identifier index holding duplicates. Both of
        the source's datetime shapes must land on the same key.
        """
        assert (
            build_capacity_identifier_value(KAPACITET_TYPE_DISPONIBLE, "12345", fra)
            == "disponible:12345:2025-01-15T08:30:00+00:00"
        )

    def test_antal_zero_survives(self) -> None:
        assert parse_antal("0") == 0
        assert parse_antal(0) == 0
        rows = [
            {
                "kapacitet_type": KAPACITET_TYPE_DISPONIBLE,
                "SENGEENHED_ID": "SE1",
                "FRA": "2025-01-01T00:00:00",
                "TIL": "2025-06-30T00:00:00",
                "ANTAL": "0",
                "dw_is_deleted": 0,
            }
        ]
        observations = _transform_capacity_to_fhir(rows, _Ctx())
        assert len(observations) == 1
        assert observations[0].valueInteger == 0
        assert observations[0].identifier[0].system == SYSTEM_IFDB_SENGEENHED_KAPACITET
        assert observations[0].code.coding[0].system == SYSTEM_RSD_WARD_UNIT_CAPACITY_TYPE
        assert observations[0].subject.identifier.system == SYSTEM_IFDB_SENGEENHED

    def test_open_period_omits_end(self) -> None:
        rows = [
            {
                "kapacitet_type": KAPACITET_TYPE_DISPONIBLE,
                "SENGEENHED_ID": "SE1",
                "FRA": "2025-10-01T00:00:00",
                "TIL": None,
                "ANTAL": "16",
                "dw_is_deleted": 0,
            }
        ]
        observations = _transform_capacity_to_fhir(rows, _Ctx())
        assert observations[0].effectivePeriod.start is not None
        assert observations[0].effectivePeriod.end is None


class TestUnresolvedSubjectCheckpoint:
    RUN_STARTED = datetime(2026, 11, 20, 21, 17)

    @staticmethod
    def _row(sengeenhed_id: str, updated_at: datetime) -> dict:
        return {
            "kapacitet_type": KAPACITET_TYPE_DISPONIBLE,
            "SENGEENHED_ID": sengeenhed_id,
            "FRA": "2026-11-11T00:00:00",
            "TIL": None,
            "ANTAL": "4",
            "dw_is_deleted": 0,
            "dw_timestamp_update": updated_at,
        }

    def _filter(self, rows: list[dict]) -> tuple[list, _UnresolvedSubjects, _Ctx]:
        ctx = _Ctx()
        updated_at: dict[str, datetime] = {}
        observations = _transform_capacity_to_fhir(rows, ctx, updated_at)
        for obs in observations:
            if obs.subject.identifier.value == "RESOLVED":
                obs.subject.id = "location-1"
        unresolved = _UnresolvedSubjects()
        kept = _filter_unresolved_subjects(
            observations, ctx, unresolved, updated_at, self.RUN_STARTED
        )
        return kept, unresolved, ctx

    def test_recent_rows_hold_checkpoint_below_the_oldest(self) -> None:
        oldest = self.RUN_STARTED - timedelta(hours=5)
        kept, unresolved, _ = self._filter(
            [
                self._row("RESOLVED", self.RUN_STARTED - timedelta(hours=9)),
                self._row("SE1", self.RUN_STARTED - timedelta(hours=1)),
                self._row("SE2", oldest),
            ]
        )
        assert len(kept) == 1
        assert (unresolved.held_back, unresolved.abandoned) == (2, 0)
        hold = datetime.fromisoformat(unresolved.checkpoint_hold)
        assert hold < oldest
        assert oldest - hold < timedelta(seconds=1)

    def test_rows_older_than_the_limit_are_abandoned_and_do_not_hold(self) -> None:
        too_old = self.RUN_STARTED - UNRESOLVED_SUBJECT_MAX_AGE - timedelta(hours=1)
        recent = self.RUN_STARTED - timedelta(hours=2)
        _, unresolved, ctx = self._filter([self._row("SE1", too_old), self._row("SE2", recent)])
        assert (unresolved.held_back, unresolved.abandoned) == (1, 1)
        hold = datetime.fromisoformat(unresolved.checkpoint_hold)
        assert hold < recent
        assert recent - hold < timedelta(seconds=1)
        gave_up = [w for w in ctx.log.warnings if w.startswith("Gave up 1")]
        assert gave_up and "SE1" in gave_up[0] and "SE2" not in gave_up[0]

    def test_only_abandoned_rows_leave_the_checkpoint_free(self) -> None:
        too_old = self.RUN_STARTED - UNRESOLVED_SUBJECT_MAX_AGE - timedelta(hours=1)
        _, unresolved, _ = self._filter([self._row("SE1", too_old)])
        assert unresolved.checkpoint_hold is None


class TestSengeenhedTransform:
    def test_dictionary_miss_omits_managing_organization_and_logs(self) -> None:
        ctx = _Ctx()
        rows = [
            {
                "OBJEKT_ID": "SE1",
                "SLETTET": "0",
                "ADMENHED_KODE": "UNKNOWN",
                "ADMENHED_NAVN": "Testafsnit",
                "ADMENHED_ORGKODE": None,
            }
        ]
        locations = _transform_ward_unit_to_fhir(rows, {}, ctx)
        assert len(locations) == 1
        assert locations[0].managingOrganization is None
        assert locations[0].name == "Testafsnit"
        assert locations[0].identifier[0].system == SYSTEM_IFDB_SENGEENHED
        assert locations[0].physicalType is None
        assert any("UNKNOWN" in msg or "dictionary" in msg.lower() for msg in ctx.log.warnings)

    def test_dictionary_hit_sets_managing_organization(self) -> None:
        rows = [
            {
                "OBJEKT_ID": "SE1",
                "SLETTET": "0",
                "ADMENHED_KODE": "K1",
                "ADMENHED_NAVN": "Hit",
                "ADMENHED_ORGKODE": "ORG",
            }
        ]
        locations = _transform_ward_unit_to_fhir(rows, {"K1": "123456789"}, _Ctx())
        assert locations[0].managingOrganization is not None
        assert locations[0].managingOrganization.identifier.system == SYSTEM_SOR
        assert locations[0].managingOrganization.identifier.value == "123456789"


class TestBedTransform:
    def test_latest_period_wins_dedup(self) -> None:
        rows = [
            {
                "BED_ID": "B1",
                "BED": "old",
                "ROOM": "R-old",
                "LOCATION_SORCODE": "111",
                "PERIOD_START_REGISTRATION": "2024-01-01T00:00:00",
            },
            {
                "BED_ID": "B1",
                "BED": "new",
                "ROOM": "R-new",
                "LOCATION_SORCODE": "222",
                "PERIOD_START_REGISTRATION": "2025-06-01T12:00:00",
            },
        ]
        folded = fold_latest_bed_rows(rows)
        assert len(folded) == 1
        assert folded[0]["BED"] == "new"
        assert folded[0]["ROOM"] == "R-new"
        assert folded[0]["LOCATION_SORCODE"] == "222"

    def test_fold_streams_and_survives_an_unreadable_timestamp(self) -> None:
        """One unreadable NVARCHAR value must not take the asset down.

        The fallback sort key used to be a naive datetime.min while parsed keys
        are aware, so the comparison raised TypeError on the first bad row.
        """
        rows = iter(
            [
                {"BED_ID": "B1", "BED": "god", "PERIOD_START_REGISTRATION": "02JAN2025:10:00:00"},
                {"BED_ID": "B1", "BED": "skrald", "PERIOD_START_REGISTRATION": "ikke-en-dato"},
            ]
        )
        folded = fold_latest_bed_rows(rows)
        assert [row["BED"] for row in folded] == ["god"]

    def test_live_row_beats_deleted_row_regardless_of_period(self) -> None:
        rows = [
            {
                "BED_ID": "B1",
                "BED": "slettet-nyere",
                "PERIOD_START_REGISTRATION": "02JUN2025:10:00:00",
                "dw_is_deleted": 1,
            },
            {
                "BED_ID": "B1",
                "BED": "levende-aeldre",
                "PERIOD_START_REGISTRATION": "02JAN2025:10:00:00",
                "dw_is_deleted": 0,
            },
        ]
        folded = fold_latest_bed_rows(rows)
        assert [row["BED"] for row in folded] == ["levende-aeldre"]

    def test_bed_is_deleted_only_when_no_live_row_remains(self) -> None:
        """The archive flag is fhir.Bed's only route to dw_is_deleted = 1."""
        deleted_only = fold_latest_bed_rows(
            [
                {
                    "BED_ID": "B1",
                    "BED": "Seng 1",
                    "PERIOD_START_REGISTRATION": "02JAN2025:10:00:00",
                    "dw_is_deleted": 1,
                }
            ]
        )
        locations = _transform_beds_to_fhir(deleted_only, _Ctx())
        assert len(locations) == 1, "en slettet seng skal stadig udsendes, ikke droppes"
        flags = [
            ext.valueInteger for ext in locations[0].extension if ext.url == "urn:fhir:isDeleted"
        ]
        assert flags == [1]

    def test_part_of_omitted_when_sor_is_null(self) -> None:
        locations = _transform_beds_to_fhir(
            [
                {
                    "BED_ID": "B1",
                    "BED": "Seng 1",
                    "ROOM": "Stue A",
                    "LOCATION_SORCODE": None,
                    "PERIOD_START_REGISTRATION": "2025-01-01T00:00:00",
                }
            ],
            _Ctx(),
        )
        assert len(locations) == 1
        assert locations[0].partOf is None
        assert locations[0].identifier[0].system == SYSTEM_IFDB_BED
        assert locations[0].physicalType.coding[0].code == CODE_LOCATION_PHYSICAL_TYPE_BED
        assert locations[0].name == "Seng 1"

    def test_bed_location_carries_current_ward_unit_code(self) -> None:
        locations = _transform_beds_to_fhir(
            [
                {
                    "BED_ID": "B1",
                    "BED": "Seng 1",
                    "ROOM": None,
                    "LOCATION_SORCODE": None,
                    "LOCATION_CODE": " 01.04.05.2.1 ",
                    "PERIOD_START_REGISTRATION": "2025-01-01T00:00:00",
                }
            ],
            _Ctx(),
        )
        ward = [e for e in locations[0].extension if e.url == EXTENSION_BED_SPACE_WARD_UNIT_CODE]
        assert len(ward) == 1
        assert ward[0].valueString == "01.04.05.2.1"


class TestEncounterEnrichment:
    def _encounter_row(self) -> dict:
        return {
            "OBJECT_ID": "ENC1",
            "PATIENT_ID": "P1",
            "STATUS_TEXT": "indlagt",
            "DELETED": 0,
            "PERIOD_START": "01JAN2025:00:00:00",
            "PERIOD_END": None,
            "CLASS_TEXT": "indlæggelse",
        }

    def test_bed_entry_has_physical_type_bd_on_the_entry(self) -> None:
        encounters = _transform_encounters_to_fhir(
            [self._encounter_row()],
            {},
            _Ctx(),
            beds_by_encounter={
                "ENC1": [
                    {
                        "BED_ID": "B1",
                        "LOCATION_CODE": "01.04.05.2.1",
                        "PERIOD_START_REGISTRATION": "02JAN2025:10:00:00",
                        "PERIOD_END_REGISTRATION": None,
                    }
                ]
            },
        )
        assert len(encounters) == 1
        assert encounters[0].location is not None
        entry = encounters[0].location[0]
        assert entry.location.identifier.system == SYSTEM_IFDB_BED
        assert entry.physicalType is not None
        assert entry.physicalType.coding[0].code == CODE_LOCATION_PHYSICAL_TYPE_BED
        # Enhedskoden ligger paa selve opholdet — joinnoeglen til WardUnit.admin_unit_code.
        ward = [e for e in (entry.extension or []) if e.url == EXTENSION_BED_SPACE_WARD_UNIT_CODE]
        assert len(ward) == 1
        assert ward[0].valueString == "01.04.05.2.1"

    def test_bed_entry_without_location_code_has_no_ward_extension(self) -> None:
        encounters = _transform_encounters_to_fhir(
            [self._encounter_row()],
            {},
            _Ctx(),
            beds_by_encounter={
                "ENC1": [
                    {
                        "BED_ID": "B1",
                        "LOCATION_CODE": None,
                        "PERIOD_START_REGISTRATION": "02JAN2025:10:00:00",
                        "PERIOD_END_REGISTRATION": None,
                    }
                ]
            },
        )
        entry = encounters[0].location[0]
        assert not [
            e for e in (entry.extension or []) if e.url == EXTENSION_BED_SPACE_WARD_UNIT_CODE
        ]

    def test_absence_is_pattern_a_with_fragment_urls(self) -> None:
        extension = build_absence_extension(
            {
                "PERIOD_START": "2025-03-01T08:00:00",
                "PERIOD_END": "2025-03-03T12:00:00",
                "TYPE_CODE": "SKS.a.admALCF01",
                "TYPE_TEXT": "Orlov",
                "EXPECTED_RETURN": "2025-03-03T12:00:00",
            }
        )
        assert extension is not None
        assert extension.url == EXTENSION_ENCOUNTER_ABSENCE
        urls = {sub.url for sub in extension.extension}
        assert f"{EXTENSION_ENCOUNTER_ABSENCE}#period" in urls
        assert f"{EXTENSION_ENCOUNTER_ABSENCE}#type" in urls
        assert f"{EXTENSION_ENCOUNTER_ABSENCE}#expectedReturn" in urls
        type_ext = next(sub for sub in extension.extension if sub.url.endswith("#type"))
        # Kildens praefiks strippes og koden baerer SKS-systemet, som for diagnoser.
        assert type_ext.valueCoding.system == SYSTEM_SKS
        assert type_ext.valueCoding.code == "ALCF01"
        assert type_ext.valueCoding.display == "Orlov"

    def test_absence_type_code_without_source_prefix_passes_through(self) -> None:
        extension = build_absence_extension(
            {"PERIOD_START": "2025-03-01T08:00:00", "TYPE_CODE": " ALCF05 ", "TYPE_TEXT": None}
        )
        type_ext = next(sub for sub in extension.extension if sub.url.endswith("#type"))
        assert type_ext.valueCoding.code == "ALCF05"
        assert type_ext.valueCoding.display is None

    def test_absence_without_type_code_emits_no_type_subextension(self) -> None:
        extension = build_absence_extension(
            {"PERIOD_START": "2025-03-01T08:00:00", "TYPE_CODE": "  "}
        )
        assert not any(sub.url.endswith("#type") for sub in extension.extension)

        encounters = _transform_encounters_to_fhir(
            [self._encounter_row()],
            {},
            _Ctx(),
            absences_by_encounter={
                "ENC1": [
                    {
                        "PERIOD_START": "2025-03-01T08:00:00",
                        "PERIOD_END": None,
                        "TYPE_CODE": "SKS.a.admALCF01",
                        "TYPE_TEXT": "Orlov",
                        "EXPECTED_RETURN": None,
                    }
                ]
            },
        )
        absence_exts = [
            ext for ext in encounters[0].extension if ext.url == EXTENSION_ENCOUNTER_ABSENCE
        ]
        assert len(absence_exts) == 1

    def test_live_verify_summary_is_aggregate_only(self) -> None:
        encounters = _transform_encounters_to_fhir(
            [self._encounter_row()],
            {},
            _Ctx(),
            beds_by_encounter={
                "ENC1": [
                    {
                        "BED_ID": "B1",
                        "PERIOD_START_REGISTRATION": "02JAN2025:10:00:00",
                        "PERIOD_END_REGISTRATION": None,
                    }
                ]
            },
            absences_by_encounter={
                "ENC1": [
                    {
                        "PERIOD_START": "2025-03-01T08:00:00",
                        "PERIOD_END": None,
                        "TYPE_CODE": "SKS.a.admALCF01",
                        "TYPE_TEXT": "Orlov",
                        "EXPECTED_RETURN": None,
                    }
                ]
            },
        )
        without_absence = _transform_encounters_to_fhir(
            [self._encounter_row()],
            {},
            _Ctx(),
            beds_by_encounter={
                "ENC1": [
                    {
                        "BED_ID": "B1",
                        "PERIOD_START_REGISTRATION": "02JAN2025:10:00:00",
                        "PERIOD_END_REGISTRATION": None,
                    }
                ]
            },
        )
        assert len(encounters) == 1
        enc = encounters[0]
        bed_entries = [
            loc
            for loc in (enc.location or [])
            if loc.location.identifier and loc.location.identifier.system == SYSTEM_IFDB_BED
        ]
        assert len(bed_entries) == 1
        assert bed_entries[0].physicalType.coding[0].code == CODE_LOCATION_PHYSICAL_TYPE_BED
        absence_exts = [
            ext for ext in (enc.extension or []) if ext.url == EXTENSION_ENCOUNTER_ABSENCE
        ]
        assert len(absence_exts) == 1
        assert any(sub.url.endswith("#period") for sub in absence_exts[0].extension)
        # Fravaer aendrer aldrig kontaktens status (ingen onleave-afledning).
        assert enc.status == without_absence[0].status
        assert enc.status != "onleave"


class TestEncounterChildFetch:
    @pytest.mark.parametrize(
        "fetch, filter_column",
        [
            (_fetch_location_data_for_batch, "LOCATION_SORCODE"),
            (_fetch_bed_space_data_for_batch, "BED_ID"),
            (_fetch_absence_data_for_batch, None),
        ],
    )
    def test_ids_are_bound_and_rows_without_the_filter_column_are_dropped(
        self, fetch, filter_column
    ) -> None:
        mssql = _FakeMssql(
            ("OBJECT_ID", "LOCATION_SORCODE", "BED_ID"),
            [("E'1", "S1", None), ("E'1", None, "B1")],
        )
        out = fetch(["E'1"], mssql)
        ((sql, params),) = mssql.cursor.executed
        assert params == ["E'1"]
        assert "E'" not in sql
        assert len(out["E'1"]) == (1 if filter_column else 2)
        if filter_column:
            assert all(row[filter_column] is not None for row in out["E'1"])


class TestBerorteKontakterSql:

    def test_every_child_archive_the_transform_reads_is_in_the_delta(self) -> None:
        """A child archive outside the delta never re-transforms the encounter it changes."""
        fetchers = [
            fetch
            for name, fetch in vars(Encounter_IFDB_dfm).items()
            if name.startswith("_fetch_") and name.endswith("_for_batch")
        ]
        assert fetchers, "found no child fetchers: the scan is broken"
        for fetch in fetchers:
            mssql = _FakeMssql(("OBJECT_ID",), [])
            fetch(["E1"], mssql)
            ((sql, _params),) = mssql.cursor.executed
            match = re.search(r"\bFROM\s+(\S+)", sql, re.IGNORECASE)
            assert match, sql
            table = match.group(1).replace("[", "").replace("]", "")
            assert table in CHILD_AFFECTED_ENCOUNTER_TABLES, (fetch.__name__, table)


class TestChildVandmaerke:
    """Child-deltaet maaler paa sit eget vandmaerke, ikke paa Encounter-checkpointet."""

    def test_uden_vandmaerke_maaler_unionen_fra_epoken(self) -> None:
        sql = _build_encounter_query(
            "2025-06-01 00:00:00", RunModeConfig(mode="delta"), child_watermark=None
        )
        child_del = sql.split("OR [OBJECT_ID] IN")[1]
        assert "1900-01-01 00:00:00" in child_del
        assert "2025-06-01 00:00:00" not in child_del

    def test_unionen_maaler_paa_vandmaerket_ikke_checkpointet(self) -> None:
        sql = _build_encounter_query(
            "2025-01-01 00:00:00",
            RunModeConfig(mode="delta"),
            child_watermark="2025-06-01 00:00:00",
        )
        # Child-grenen skal bruge vandmaerket; kontaktens eget delta bruger
        # checkpointet. Begge datoer optraeder, men child-unionen kun med den ene.
        child_del = sql.split("OR [OBJECT_ID] IN")[1]
        assert "2025-06-01 00:00:00" in child_del
        assert "2025-01-01 00:00:00" not in child_del

    def test_vandmaerket_har_eget_navn(self) -> None:
        assert CHILD_DELTA_WATERMARK_SUBJECT == "Encounter_ChildDelta"
        assert CHILD_DELTA_WATERMARK_SUBJECT != "Encounter"


class TestKapacitetModellering:
    """Kategori og kodesystem: en aftager skal kunne filtrere uden forhåndsviden."""

    def _row(self) -> dict:
        return {
            "kapacitet_type": KAPACITET_TYPE_DISPONIBLE,
            "SENGEENHED_ID": "SE1",
            "FRA": "2025-01-01T00:00:00",
            "TIL": None,
            "ANTAL": "12",
            "dw_is_deleted": 0,
        }

    def test_kapacitet_baerer_en_kategori(self) -> None:
        observations = _transform_capacity_to_fhir([self._row()], _Ctx())
        codings = [
            coding
            for category in (observations[0].category or [])
            for coding in (category.coding or [])
        ]
        assert [(c.system, c.code) for c in codings] == [
            (SYSTEM_RSD_OBSERVATION_CATEGORY, CODE_OBSERVATION_CATEGORY_BED_CAPACITY)
        ]

    def test_kategorien_projiceres_i_viewet(self) -> None:
        columns = {
            column["name"]: column["path"]
            for block in _load_view("ward_unit_capacity_view")["select"]
            for column in block["column"]
        }
        assert "category_code" in columns
        assert SYSTEM_RSD_OBSERVATION_CATEGORY in columns["category_code"]


class TestExtensionKonvention:
    """Én konvention: fragment-URL'er, ikke bare sub-navne.

    SoF-stien extension.extension.where(url='kode') filtrerer IKKE på
    parent-URL'en, så et generisk sub-navn på én extension kan opsamles af en
    anden extensions sti på samme ressource.
    """

    def test_admenhed_bruger_fragment_urler(self) -> None:
        ext = build_admenhed_extension("1.2.3", "Afsnit A", "ORG1")
        assert ext is not None
        urls = sorted(sub.url for sub in ext.extension)
        assert urls == [
            f"{EXTENSION_SENGEENHED_ADMENHED}#kode",
            f"{EXTENSION_SENGEENHED_ADMENHED}#navn",
            f"{EXTENSION_SENGEENHED_ADMENHED}#orgkode",
        ]

    def test_viewet_laeser_de_samme_fragment_urler(self) -> None:
        paths = " ".join(
            column["path"]
            for block in _load_view("ward_unit_view")["select"]
            for column in block["column"]
        )
        for field in ("kode", "navn", "orgkode"):
            assert f"{EXTENSION_SENGEENHED_ADMENHED}#{field}" in paths
            assert f"where(url='{field}')" not in paths


class TestAdmenhedOrdbog:
    """Organisationskoblingen skal komme fra sengeopholdene, ikke fra aktivitetsdata.

    LOCATION_CODE og LOCATION_SORCODE staar paa samme raekke i
    ENCOUNTER_BED_SPACE_HISTORY -- samme kodeomraade som ADMENHED_KODE, og
    samme SOR-kolonne der saetter Bed.partOf. Et opslag hoestet fra
    aktivitetsresultat/ris_ydelse ville udlede en organisationsrelation af et
    kodesammentraef i et andet domaene.
    """

    def test_ordbogen_bruger_ikke_aktivitetsdata(self) -> None:
        flat = admenhed_dictionary_sql().replace("[", "").replace("]", "")
        assert "aktivitetsresultat" not in flat
        assert "ris_ydelse" not in flat


class TestChildVandmaerkeFremrykning:
    """Hvornaar child-vandmaerket maa rykke."""

    _IDS = RunModeConfig(
        mode="ids",
        id_filter_column="OBJECT_ID",
        id_filter_values=["X"],
        advance_checkpoint=True,
    )

    @pytest.mark.parametrize(
        ("cfg", "hentede", "last_mode", "forventet"),
        [
            # Ellers bliver last_mode staaende paa 'reset'.
            (RunModeConfig(mode="delta"), 0, "reset", True),
            (RunModeConfig(mode="delta"), 0, "delta", False),
            (RunModeConfig(mode="delta"), 10, "delta", True),
            # full_load tager alle kontakter, saa child-raekkerne er laest.
            (RunModeConfig(mode="full_load"), 10, None, True),
            # ids laeser ikke child-raekkerne, heller ikke med advance_checkpoint=True.
            (_IDS, 0, "reset", False),
            (_IDS, 10, "reset", False),
            (_IDS, 10, "delta", False),
            (RunModeConfig(mode="delta", advance_checkpoint=False), 10, "reset", False),
        ],
    )
    def test_skal_rykke_child_vandmaerke(self, cfg, hentede, last_mode, forventet) -> None:
        assert _skal_rykke_child_vandmaerke(cfg, hentede, last_mode) is forventet


class TestChildVandmaerkeOpslag:
    """_child_watermark_mode skal slaa op med DfmManagers egne noegler, ikke haandskrevne."""

    def test_bruger_tilstandstabellen_og_mappingen_fra_dfm_manager(self) -> None:
        from core.dfm_manager import SCHEMA_TO_TARGET_TYPE, DfmManager

        kald: list[tuple[str, tuple]] = []

        class _Cursor:
            def execute(self, sql: str, params: tuple = ()) -> None:
                kald.append((sql, params))

            def fetchone(self):
                return ("reset",)

            def close(self) -> None:
                pass

        class _Conn:
            def cursor(self) -> _Cursor:
                return _Cursor()

            def __enter__(self) -> _Conn:
                return self

            def __exit__(self, *exc: object) -> bool:
                return False

        class _Mssql:
            def get_connection(self) -> _Conn:
                return _Conn()

        assert _child_watermark_mode(_Mssql()) == "reset"  # type: ignore[arg-type]
        ((sql, params),) = kald
        assert DfmManager.STATE_TABLE in sql
        assert "'fhir_resource'" not in sql and "'staging'" not in sql, "noeglerne er parametre"
        assert params == (
            "staging",
            SCHEMA_TO_TARGET_TYPE["fhir_server"],
            "fhir_server",
            CHILD_DELTA_WATERMARK_SUBJECT,
        )


class TestChildGrainReconcile:
    """Without the reconcile the child-affected delta buys nothing.

    A removed department stay, bed stay or absence simply stops being emitted;
    only the reconcile retires the row that fhir.Encounter_Location /
    _BedSpace / _Absence still holds.
    """

    def test_child_views_retire_stale_rows(self) -> None:
        child_views = {
            name: cfg
            for name, cfg in SOF_RESOURCE_CONFIGS.items()
            if cfg.get("resource_table") == "encounter"
            and cfg["primary_keys"] != [cfg["id_column"]]
        }
        assert child_views, "found no Encounter child views: the scan is broken"
        for name, cfg in child_views.items():
            assert cfg.get("child_grain_reconcile") is True, name
            assert cfg["id_column"] == "encounter_id", name


class TestPipelineRegistration:
    def test_ward_unit_depends_on_archive_and_dictionary_source(self) -> None:
        """Sengeopholdene er dep: SOR-koblingen hoestes fra dem."""
        assert_deps(
            fhir_server_location_ward_unit_dfm,
            "fhir_server_location_ward_unit_dfm",
            allowed_prefixes=DFM_PRODUCER_PREFIXES,
            required={"arc_sengeenhed_ifdb", "arc_encounter_bed_space_history_ifdb"},
        )

    def test_kapacitet_depends_on_archives_and_sengeenhed(self) -> None:
        assert_deps(
            fhir_server_observation_ward_unit_capacity_dfm,
            "fhir_server_observation_ward_unit_capacity_dfm",
            allowed_prefixes=DFM_PRODUCER_PREFIXES,
            required={
                "arc_sengeenhed_disponible_ifdb",
                "arc_sengeenhed_normerede_ifdb",
                "fhir_server_location_ward_unit_dfm",
            },
        )

    def test_bed_depends_on_history_and_department_location(self) -> None:
        assert_deps(
            fhir_server_location_bed_dfm,
            "fhir_server_location_bed_dfm",
            allowed_prefixes=DFM_PRODUCER_PREFIXES,
            required={
                "arc_encounter_bed_space_history_ifdb",
                "fhir_server_location_dfm",
                "fhir_server_location_bom_ifdb_dfm",
            },
        )

    def test_encounter_depends_on_bed_and_absence(self) -> None:
        key = AssetKey.from_user_string("fhir_server_encounter_dfm")
        deps = fhir_server_encounter_dfm.asset_deps[key]
        assert AssetKey.from_user_string("arc_encounter_bed_space_history_ifdb") in deps
        assert AssetKey.from_user_string("arc_absence_ifdb") in deps
        assert AssetKey.from_user_string("fhir_server_location_bed_dfm") in deps

    def test_new_sof_assets_wait_for_their_producers(self) -> None:
        for sof_asset, sof_key, producer in (
            (sof_ward_unit_dfm, "sof_ward_unit_dfm", "fhir_server_location_ward_unit_dfm"),
            (
                sof_ward_unit_capacity_dfm,
                "sof_ward_unit_capacity_dfm",
                "fhir_server_observation_ward_unit_capacity_dfm",
            ),
            (sof_bed_dfm, "sof_bed_dfm", "fhir_server_location_bed_dfm"),
            (
                sof_encounter_bed_space_dfm,
                "sof_encounter_bed_space_dfm",
                "fhir_server_encounter_dfm",
            ),
            (sof_encounter_absence_dfm, "sof_encounter_absence_dfm", "fhir_server_encounter_dfm"),
        ):
            assert_deps(
                sof_asset,
                sof_key,
                allowed_prefixes=SOF_PREFIXES,
                required={"fhir_sof_infrastructure", producer},
            )

    def test_unique_index_specs_cover_new_identifier_systems(self) -> None:
        specs = set(IDENTIFIER_UNIQUE_INDEX_SPECS)
        assert ("Location", SYSTEM_IFDB_SENGEENHED) in specs
        assert ("Location", SYSTEM_IFDB_BED) in specs
        assert ("Observation", SYSTEM_IFDB_SENGEENHED_KAPACITET) in specs


@pytest.mark.parametrize("view_name", ["encounter_bed_space_view", "bed_view"])
def test_bed_views_project_ward_unit_code(view_name: str) -> None:
    """Joinnoeglen fra belaegning til kapacitet skal naa den flade tabel."""
    import json

    view = json.loads((VIEW_DEFINITIONS_DIR / f"{view_name}.json").read_text())

    def columns(select):
        out = []
        for s in select:
            out += [c for c in s.get("column", [])]
            out += columns(s.get("select", []))
        return out

    ward = [c for c in columns(view["select"]) if c["name"] == "ward_unit_code"]
    assert len(ward) == 1
    assert "urn:source:ifdb:bed_space_ward_unit_code" in ward[0]["path"]
