# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""DQA subjects for the MySupply archive tables (arc.mysupply_* on the Staging server / DSA).

Each table is reconciled weekly against the MySupply source on ``id``. The
extracts have no flow-start ceiling and re-read the last ``lookback_days`` of
``FakturaDato`` every run, so a source row only counts as missing once it is
older than that window, or when its ``FakturaDato`` is NULL or unparseable
(including a row without a header) -- the rows the delta will never fetch.
Missing, vanished and soft-deleted-but-present keys are captured to
dqa.RemediationQueue, and ``dqa_arc_remediation`` fixes every entity right after each
weekly check that the post-ETL sensor started (``auto_remediation``).

Anchors are ``dqa_arc_mysupply_<entity>_weekly`` in ``dqa_arc_mysupply_weekly_job``.
"""

from __future__ import annotations

from dqa.config.arc_common import ArchiveSource, build_arc_subject
from dqa.model import DqaSubject
from DSI.mssql.archive.mysupply_archive_configs import (
    HEADER_ALLOWANCE_CHARGE_ARCHIVE_CONFIG,
    HEADER_ARCHIVE_CONFIG,
    LINE_ALLOWANCE_CHARGE_ARCHIVE_CONFIG,
    LINE_ARCHIVE_CONFIG,
    METADATA_ARCHIVE_CONFIG,
)
from DSI.mssql.extract.mysupply_extract_configs import MYSUPPLY_DFM_EXTRACT_CONFIGS

MYSUPPLY_ARC_SOURCE = ArchiveSource(
    name="mysupply",
    dialect="mssql",
    source_resource="mysupply_mssql",
    monitored_jobs=("erp_daily_dfm_job",),
    deleted_column="dw_is_deleted",
    remediation=True,
    auto_remediation=True,
    in_list_chunk_size=5_000,
)

_EXTRACT_BY_TARGET = {cfg.target_table: cfg for cfg in MYSUPPLY_DFM_EXTRACT_CONFIGS}

MYSUPPLY_ARC_SUBJECTS: list[DqaSubject] = [
    build_arc_subject(
        MYSUPPLY_ARC_SOURCE,
        f"arc_{cfg.target_table}",
        f"{cfg.target_schema}.{cfg.target_table}",
        None,
        cfg,
        _EXTRACT_BY_TARGET[cfg.source_table],
    )
    for cfg in (
        HEADER_ARCHIVE_CONFIG,
        METADATA_ARCHIVE_CONFIG,
        LINE_ARCHIVE_CONFIG,
        HEADER_ALLOWANCE_CHARGE_ARCHIVE_CONFIG,
        LINE_ALLOWANCE_CHARGE_ARCHIVE_CONFIG,
    )
]
