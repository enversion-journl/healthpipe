# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Unit tests for the lossless XML parse in the aktivitetsresultat asset transform.

- Deterministic output: parallel parsing produces exactly the same parsed component
  payloads, context and errors, in the same row order, as sequential parsing.
- OPDATERET_TID, in either archive shape, reaches the parsed rows and context.

Parity of the full dict build between parallel and sequential parsing is covered in
``test_aktivitetsresultat_dict_determinism.py``.
"""

from __future__ import annotations

from datetime import datetime

import dagster as dg
import pytest
from core.parallel import ParallelPolicy, ParallelStage
from DSA.FHIR.utils.ifdb import xml_parsing_workers as akt_xml
from tests.validation.test_xml_parser_massive_diff import _build_massive_cases

pytestmark = pytest.mark.unit


def _build_asset_rows(num_cases: int = 1200) -> list[dict]:
    """Build synthetic AKTIVITETSRESULTAT-like rows for asset-level testing."""
    cases = _build_massive_cases(num_cases)
    rows: list[dict] = []
    for tc in cases:
        aktivitets_id = tc["aktivitets_id"]
        rows.append(
            {
                "OBJEKT_ID": aktivitets_id,
                "PATIENT_ID": aktivitets_id + 100000,
                "ENCOUNTER_ID": aktivitets_id + 200000,
                "EPISODE_OF_CARE_ID": aktivitets_id + 300000,
                "AKTIVITETTYPE_KODE": "A01",
                "AKTIVITETTYPE_KODETEKST": "Aktivitet",
                "RESULTATTYPE_KODE": "R01",
                "RESULTATTYPE_KODETEKST": "Resultat",
                "OVERSKRIFT": f"OBS_{aktivitets_id}",
                "XML": tc["xml"],
                "KLADDE": 0,
                "PERIOD_START": "2024-01-15T10:30:00",
                "SLETTET": 0,
            }
        )
    return rows


def _stage_with_workers(
    stage: ParallelStage,
    *,
    max_workers: int,
    threshold: int = 1,
    chunksize: int = 100,
) -> ParallelStage:
    """Return a test copy of a stage with deterministic worker settings."""
    return ParallelStage(
        stage_id=stage.stage_id,
        policy=ParallelPolicy(
            max_workers=max_workers,
            parallel_threshold=threshold,
            chunksize=chunksize,
            executor_kind=stage.policy.executor_kind,
        ),
        max_logged_errors=stage.max_logged_errors,
        mp_context=stage.mp_context,
        before_parallel_start=stage.before_parallel_start,
    )


def test_parse_lossless_carries_opdateret_tid_from_archive_row():
    """OPDATERET_TID, in either archive shape, reaches the parsed rows and kontekst."""
    rows = _build_asset_rows(3)
    rows[0]["OPDATERET_TID"] = "16MAY2025:11:39:05"
    rows[1]["OPDATERET_TID"] = "2025-05-16T11:39:05"
    rows[2]["OPDATERET_TID"] = None

    parsed, kontekst, _ = akt_xml._parse_xml_lossless_for_rows(rows, dg.get_dagster_logger())

    expected = datetime(2025, 5, 16, 11, 39, 5)
    assert [k.opdateret_tid.replace(tzinfo=None) for k in kontekst[:2]] == [expected, expected]
    assert kontekst[2].opdateret_tid is None
    assert all(r.opdateret_tid == kontekst[0].opdateret_tid for r in parsed[0])


@pytest.mark.slow
def test_parallel_parse_lossless_is_deterministic(monkeypatch):
    """Parallel lossless parse helper must match sequential output exactly."""
    rows = _build_asset_rows(1500)
    logger = dg.get_dagster_logger()

    monkeypatch.setattr(
        akt_xml,
        "_XML_LOSSLESS_PARSE_STAGE",
        _stage_with_workers(akt_xml._XML_LOSSLESS_PARSE_STAGE, max_workers=1),
    )
    seq_parsed, seq_kontekst, seq_errors = akt_xml._parse_xml_lossless_for_rows(rows, logger)

    monkeypatch.setattr(
        akt_xml,
        "_XML_LOSSLESS_PARSE_STAGE",
        _stage_with_workers(akt_xml._XML_LOSSLESS_PARSE_STAGE, max_workers=4),
    )
    par_parsed, par_kontekst, par_errors = akt_xml._parse_xml_lossless_for_rows(rows, logger)

    assert par_errors == seq_errors
    assert len(par_parsed) == len(seq_parsed)
    for i in range(len(seq_parsed)):
        assert par_parsed[i] == seq_parsed[i], f"Mismatch at index {i}"
    for i in range(len(seq_kontekst)):
        assert par_kontekst[i] == seq_kontekst[i], f"Kontekst mismatch at index {i}"
