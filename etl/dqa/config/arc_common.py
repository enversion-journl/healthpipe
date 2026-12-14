# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Shared builder for the arc.* source reconciliation subjects, one call per archive table.

Each source system that DFM extracts and archives is described once by an
``ArchiveSource``; each of its archive tables then becomes a subject whose merge
key and delta window come from that table's ``ArchiveMergeConfig`` and
``DfmExtractConfig``, so DQA cannot drift from the archive's grain or the
extract's window.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from core.dfm_config import ArchiveMergeConfig
from dqa.model import Cadence, CheckSpecification, DqaSubject, ReplaySpec, Severity, Track
from DSI.connectors.extract_config import DfmExtractConfig

_RES = "mssql_target_staging"  # arc.* live on the Staging server (DSA)
_DELTA_VALUE = "dqa_delta_value"  # the extract's delta projected beside the merge keys


@dataclass(frozen=True)
class ArchiveSource:
    """One source system whose arc.* tables are reconciled against it."""

    name: str  # job segment and name_suffix, e.g. "mysupply" -> dqa_arc_mysupply_weekly_job
    dialect: str  # SQL dialect of the source: "oracle" | "mssql"
    source_resource: str  # Dagster resource key of the source connection
    monitored_jobs: tuple[str, ...]  # ETL jobs whose success settles the arc tables
    # The arc tables' soft-delete column, or None when they have none.
    deleted_column: str | None = None
    # Served by dqa_arc_remediation: the check queues its gaps for replay and soft-delete.
    remediation: bool = False
    # Remediate every entity after each weekly check the source's post-ETL sensor started.
    auto_remediation: bool = False
    # Keys per IN-list when remediation looks up or replays keys (Oracle caps it at 1000).
    in_list_chunk_size: int = 1000

    def __post_init__(self) -> None:
        if self.auto_remediation and not self.remediation:
            raise ValueError(f"ArchiveSource {self.name}: auto_remediation needs remediation=True.")


def _base_table(extract_config: DfmExtractConfig, dialect: str = "mssql") -> str:
    if dialect == "oracle":
        return f"{extract_config.source_schema}.{extract_config.source_table}"
    return f"[{extract_config.source_schema}].[{extract_config.source_table}]"


def _replay_filter_column(extract_config: DfmExtractConfig, key: str) -> str:
    """The column an ids-mode extract filters on: ``key``, alias-qualified in a join extract."""
    if not extract_config.select_from_expr:
        return key
    select_list = re.split(r"\bFROM\b", extract_config.select_from_expr, maxsplit=1, flags=re.I)[0]
    match = re.search(rf"\b(\w+)\.{re.escape(key)}\b", select_list)
    if match is None:
        raise ValueError(
            f"{extract_config.target_table}: the select list of select_from_expr has no "
            f"alias-qualified {key}."
        )
    return f"{match.group(1)}.{key}"


def _derived_source(
    archive_config: ArchiveMergeConfig, extract_config: DfmExtractConfig
) -> tuple[str, tuple[str, tuple[str, str]] | None]:
    """The source the extract reads, as (source_table, (bound column, checkpoint row) or None).

    A datetime delta without a flow-start ceiling is projected beside the merge
    keys and bounded at the checkpoint the extract's window starts from.
    """
    if extract_config.select_from_expr:
        raise ValueError(
            f"{extract_config.target_table}: a select_from_expr extract needs an explicit "
            f"source_table."
        )
    table = _base_table(extract_config)
    if extract_config.upper_bound_column:
        if "." in extract_config.upper_bound_column:
            raise ValueError(
                f"{extract_config.target_table}: a ceiling on a joined table needs an explicit "
                f"source_table that projects it."
            )
        return table, None
    delta = extract_config.effective_delta_col
    checkpoint_from = extract_config.checkpoint_from
    if (
        extract_config.is_full_load
        or not delta
        or extract_config.checkpoint_type != "datetime"
        or checkpoint_from is None
    ):
        return table, None
    keys = ", ".join(f"[{k}]" for k in archive_config.merge_keys)
    source = f"(SELECT {keys}, {delta} AS [{_DELTA_VALUE}] FROM {table}) src"
    return source, (_DELTA_VALUE, checkpoint_from)


def build_arc_subject(
    source: ArchiveSource,
    name: str,
    table: str,
    source_table: str | None,
    archive_config: ArchiveMergeConfig,
    extract_config: DfmExtractConfig,
    normalize_columns: list[str] | None = None,
    *,
    arc_asset: str | None = None,
) -> DqaSubject:
    """The weekly source_archive_reconciliation subject for one archive table.

    ``source_table=None`` derives the source and its bound from ``extract_config``;
    ``arc_asset`` names an archive asset that is not ``arc_<archive target table>``.
    """
    key_columns = list(archive_config.merge_keys)
    delta_bound = None
    base_table = _base_table(extract_config, source.dialect)
    if source_table is None:
        source_table, delta_bound = _derived_source(archive_config, extract_config)
    params: dict[str, Any] = {
        "source_table": source_table,
        "key_columns": key_columns,
        "deleted_column": source.deleted_column,
        "dialect": source.dialect,
        "source_resource": source.source_resource,
    }
    if normalize_columns:
        params["normalize_columns"] = list(normalize_columns)
    if source_table != base_table:
        params["source_base_table"] = base_table
    if archive_config.revive_soft_deleted and source.deleted_column:
        params["flag_present_but_marked_deleted"] = True

    ceiling_column = extract_config.upper_bound_column
    if ceiling_column:
        # A join-delta extract qualifies the column; the reconciliation source does not.
        params["flow_start_bound_column"] = ceiling_column.split(".")[-1]
        if extract_config.flow_start_from:
            params["flow_start_state"] = list(extract_config.flow_start_from)
    elif delta_bound:
        # The next delta re-reads lookback_days before its checkpoint, so only an older row is a gap.
        bound_column, checkpoint_row = delta_bound
        params["flow_start_bound_column"] = bound_column
        params["flow_start_state"] = list(checkpoint_row)
        params["flow_start_lookback_days"] = extract_config.lookback_days

    # A composite key replays every row of its first column's values; the merge upserts them.
    # A full-load extract ignores an ids filter, so it gets no replay assets.
    replay = None
    if source.remediation:
        replays = not extract_config.is_full_load
        replay = ReplaySpec(
            key_column=key_columns[0],
            entity=name,
            filter_column=_replay_filter_column(extract_config, key_columns[0]),
            ext_asset=f"ext_{extract_config.target_table}" if replays else None,
            arc_asset=(arc_asset or f"arc_{archive_config.target_table}") if replays else None,
        )
        params["capture_remediation"] = True

    return DqaSubject(
        name=name,
        track=Track.ARCHIVE,
        source=source.name,
        table=table,
        resource_key=_RES,
        identity_column=key_columns[0],
        checks=(
            CheckSpecification(
                check_type="source_archive_reconciliation",
                severity=Severity.ERROR,
                cadence=Cadence.WEEKLY,
                params=params,
                name_suffix=f"vs_{source.name}",
                requires=(source.source_resource,),
            ),
        ),
        replay=replay,
    )
