# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Incremental refresh of materialized fhir.SFI_datapoint_store on DSO.

Strategy:
    1. Read the store's DFM checkpoint (meta.DFMState on staging, scope sfi_store).
    2. Find changed resources (Observation + QuestionnaireResponse) from the checkpoint
       using DSO's own dw_timestamp_update / dw_timestamp_insert on the upstream FHIR tables.
    3. Validate QR join-key health for only those resources.
    4. Apply via scoped DELETE + direct INSERT...SELECT within one transaction.
    5. Advance the checkpoint only after successful commit.

Without a checkpoint, or in full_load, the store is rebuilt by the batched reconciliation.

Runs after FHIR flat-table sync and codesystem.sfi_* sync so consumer views
(fhir.SFI_datapoint, vw_fhir.SFI_datapoint) serve pre-joined rows with indexes.
"""

import os
import re
import time
from datetime import datetime
from typing import Any, Literal, NamedTuple

import dagster as dg
from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from DSO.load import sfi_store_partitioning as _part
from DSO.load.sync_dfm import DSO_DFM_SCOPE
from infrastructure.utils.ddl_loader import execute_sql_file
from utils.fhir.sfi_consumers import sfi_consumers_absent, sfi_store_rebuild_pending
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

_STORE_TABLE = "[fhir].[SFI_datapoint_store]"
_STORE_DDL_FILE = "tables/fhir/02_sfi_datapoint_store.sql"
_BUILD_VIEW = "[fhir].[SFI_datapoint_build]"
_REFRESH_LOCK_NAME = "fhir.SFI_datapoint_store.refresh"

STORE_DFM_SCOPE = "sfi_store"
STORE_DFM_SCHEMA = "fhir"
STORE_DFM_TABLE = "SFI_datapoint_store"
# A rebuild in slices keeps two rows beside the store's checkpoint: the checkpoint the store gets
# when the rebuild is done, and the last partition whose slice is in the store.
REBUILD_START_SCOPE = "sfi_store_rebuild_start"
REBUILD_DONE_SCOPE = "sfi_store_rebuild_done"
_REBUILD_SLICE_MIN_RESOURCES = 10_000_000
_REBUILD_RESOURCES_TABLE = "[fhir].[SFI_datapoint_store_genopbygning]"
# The DSO syncs that write the store's sources; a run still in flight holds the checkpoint back.
_SOURCE_WRITERS = (
    ("fhir", "Observation"),
    ("fhir", "QuestionnaireResponse"),
    ("fhir", "QuestionnaireResponse_item"),
)
_QR_PREFLIGHT_MODE_ENV = "SFI_DATAPOINT_QR_PREFLIGHT_MODE"
_QR_PREFLIGHT_MODE_WARN = "warn"
_QR_PREFLIGHT_MODE_FAIL = "fail"
_QR_PREFLIGHT_MODE_SKIP = "skip"
_RECONCILIATION_BATCH_SIZE_ENV = "SFI_DATAPOINT_RECONCILIATION_BATCH_SIZE"
_DEFAULT_RECONCILIATION_BATCH_SIZE = 250_000
_INCREMENTAL_BATCH_SIZE_ENV = "SFI_DATAPOINT_INCREMENTAL_BATCH_SIZE"
# Mindst ~150k ressourcer pr. portion giver over 102.400 rækker pr. INSERT, som er
# columnstorens grænse for at komprimere direkte i stedet for at lande i deltastore (målt:
# 50k-portioner gav 290 µs/række mod 43 µs i genopbygningen). Det daglige delta er
# mindre end én portion uanset.
_DEFAULT_INCREMENTAL_BATCH_SIZE = 250_000
_QR_ZERO_WARN_THRESHOLD_ENV = "SFI_DATAPOINT_QR_ZERO_WARN_THRESHOLD"
_DEFAULT_QR_ZERO_WARN_THRESHOLD = 0
# Backfill-tilstand for storens indeks: over grænsen (antal ændrede ressourcer i
# kørslen) slås de brede nonclustered indeks fra før portionsløkken og
# genopbygges efter. Den daglige delta (~250k ressourcer) rammer aldrig grænsen.
_BACKFILL_INDEX_MODE_ENV = "SFI_DATAPOINT_BACKFILL_INDEX_MODE"
_BACKFILL_INDEX_MODE_AUTO = "auto"
_BACKFILL_INDEX_MODE_ALWAYS = "always"
_BACKFILL_INDEX_MODE_NEVER = "never"
_BACKFILL_MIN_RESOURCES_ENV = "SFI_DATAPOINT_BACKFILL_MIN_RESOURCES"
_DEFAULT_BACKFILL_MIN_RESOURCES = 1_000_000
# Indeks, der ALDRIG slås fra ud over de unikke (som kandidat-SQL'en selv udelader).
# Storen er en columnstore: DELETE-joinet pr. portion er en scanning af columnstoren i
# batch-tilstand (ingen B-træ på ressource-id), så intet indeks er påkrævet for det.
_BACKFILL_KEEP_INDEXES: frozenset[str] = frozenset()
# Run-tags, der overstyrer miljøet for én kørsel (målekørsler på små vinduer):
#   sfi_datapoint/backfill_index_mode = auto|always|never
#   sfi_datapoint/backfill_min_resources = <heltal>
_BACKFILL_INDEX_MODE_TAG = "sfi_datapoint/backfill_index_mode"
_BACKFILL_MIN_RESOURCES_TAG = "sfi_datapoint/backfill_min_resources"
# Backfill-strategi, når porten ovenfor er åben (se sfi_store_partitioning). Hvis
# SWITCH-stien ikke performer, er byggeforespørgslen den tilbageværende post: mål den
# isoleret, og overvej at materialisere byggeviewets QR-ben pr. portion først.
#   auto            – SWITCH-stien, når storen er partitioneret og stikprøven viser,
#                     at vinduet overvejende rammer tomme partitioner; ellers
#                     indeks-frakobling som hidtil.
#   switch          – SWITCH-stien (falder tilbage til disable_indexes på en
#                     upartitioneret store, med advarsel).
#   disable_indexes – kun indeks-frakobling (C-a), uanset partitionering.
#   none            – ingen backfill-håndtering (alle indeks på, hver række vedligeholdes).
_BACKFILL_STRATEGY_ENV = "SFI_DATAPOINT_BACKFILL_STRATEGY"
_BACKFILL_STRATEGY_TAG = "sfi_datapoint/backfill_strategy"
_BACKFILL_STRATEGY_AUTO = "auto"
_BACKFILL_STRATEGY_SWITCH = "switch"
_BACKFILL_STRATEGY_DISABLE = "disable_indexes"
_BACKFILL_STRATEGY_NONE = "none"
_BACKFILL_STRATEGIES = (
    _BACKFILL_STRATEGY_AUTO,
    _BACKFILL_STRATEGY_SWITCH,
    _BACKFILL_STRATEGY_DISABLE,
    _BACKFILL_STRATEGY_NONE,
)

_REFRESH_INSERT_COLUMNS = """
    [datapoint_key],
    [fhir_resource_id],
    [source_resource_id],
    [source_link_id],
    [source_item_key],
    [source_answer_index],
    [source_last_updated],
    [ifdb_aktivitet_id],
    [ifdb_aktivitet_sfi_id],
    [patient_id],
    [encounter_id],
    [organization_id],
    [practitioner_id],
    [practitioner_display],
    [source_resource],
    [occurred_at],
    [occurred_at_dt],
    [source_model_name],
    [source_model_version],
    [source_element_id],
    [source_element_name],
    [source_element_label],
    [sfi_path],
    [source_hierarchy_path],
    [source_group_path],
    [source_repetition_path],
    [klynge_niveau],
    [repetition_niveau],
    [raekke_type],
    [klynge_type],
    [klynge_valg_ledetekst],
    [element_code],
    [element_display],
    [value_type],
    [has_value],
    [value_int],
    [value_dec],
    [value_text],
    [value_datetime],
    [value_bool],
    [value_quantity],
    [value_unit],
    [value_coding_code],
    [value_coding_display],
    [element_nummer],
    [klynge_id],
    [klynge_id_hierarki],
    [klynge_parent_id],
    [repetition_id],
    [element_kode],
    [element_original_kode],
    [element_administrativ_enhed_id],
    [klynge_navne],
    [klynge_ledetekster],
    [klynge_ledetekst],
    [repetition_id_hierarki],
    [opdateret_tid],
    [xml_status],
    [xml_status_text],
    [refreshed_at]
"""

# NB: the SFI DSO syncs are the unpartitioned DFM assets
# (and Encounter already). A dep on a non-existent asset key is
# treated as an external asset by Dagster — the ordering edge silently
# disappears — so these lists MUST name the _dfm variants. The daily refresh
# asset itself must also live in fhir_dso_sync_dfm so it is selected by
# ifdb_dfm_daily_job: a dep on an asset outside the running job is likewise
# external, so both ends of the edge have to be in the same job.
_SFI_DSO_DFM_DEPS = [
    "dso_sync_fhir_observation_dfm",
    "dso_sync_fhir_questionnaire_response_dfm",
    "dso_sync_fhir_questionnaire_response_item_dfm",
    "dso_sync_fhir_questionnaire_item_dfm",
    "dso_sync_fhir_encounter_dfm",
]

# One list for all three refresh assets: every variant reads the same DSO
# tables, so their upstreams are identical.
_SFI_UPSTREAM_DEPS = [
    "dso_infra_views_fhir",
    "dso_infra_fhir",
    *_SFI_DSO_DFM_DEPS,
    "dso_sync_codesystem_sfi_concept",
    "dso_sync_codesystem_sfi_properties",
]


def _refresh_columns() -> list[str]:
    return re.findall(r"\[(\w+)\]", _REFRESH_INSERT_COLUMNS)


def _build_source_high_water_sql() -> str:
    """Newest dw_timestamp_effective per source of the store (SFI observations, QR and QR
    items), then DSO's current write time."""
    return f"""
        SELECT
            (SELECT MAX(o.[dw_timestamp_effective]) FROM [fhir].[Observation] o
             WHERE o.[element_system] = N'urn:dk:ifdb:sfi'),
            (SELECT MAX(qr.[dw_timestamp_effective]) FROM [fhir].[QuestionnaireResponse] qr),
            (SELECT MAX(qri.[dw_timestamp_effective]) FROM [fhir].[QuestionnaireResponse_item] qri),
            {WRITE_TIMESTAMP_UTC};
    """


def _source_high_water(cursor: Any) -> datetime | None:
    """The newest DSO stamp among the sources, the run's upper bound; None when empty.

    Capped at DSO's current write time: stamps written in Danish local time before DSO
    stamped in UTC lie up to two hours ahead, and a checkpoint there would skip the UTC
    stamps written in between.
    """
    cursor.execute(_build_source_high_water_sql())
    *sources, now = cursor.fetchone()
    stamps = [stamp for stamp in sources if stamp is not None]
    return min(max(stamps), now).replace(microsecond=0) if stamps else None


def _format_stamp(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def _parse_checkpoint(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.strip()[:19]) if value else None


def _next_checkpoint(dfm: Any, high_water: datetime | None) -> datetime | None:
    """The high-water mark, held back to the start of a source's DSO sync still in flight.

    A DSO write is stamped when its statement starts but becomes visible at commit, so a
    checkpoint past an uncommitted write would skip its rows for good.
    """
    if high_water is None:
        return None
    bound = _format_stamp(high_water)
    held = [
        dfm.safe_reader_checkpoint(bound, writer=writer, writer_scope=DSO_DFM_SCOPE)
        for writer in _SOURCE_WRITERS
    ]
    return min(_parse_checkpoint(value) or high_water for value in held)


def _build_changed_resources_sql(
    last_watermark_str: str, upper_bound_str: str | None = None
) -> str:
    """Build SQL that populates #changed_resources with resource IDs changed from the checkpoint.

    The timestamp string must be in 'YYYY-MM-DD HH:MM:SS' format (same convention as
    build_delta_merge_statement in the rest of DSO load).

    ``upper_bound_str`` caps the selection at the high-water mark captured before the scan.

    Change detection filters on the PERSISTED computed column
    ``dw_timestamp_effective`` (= ISNULL(dw_timestamp_update, dw_timestamp_insert),
    added by migrations/20260609_fhir_delta_discovery_effective_timestamp.sql)
    so the watermark predicate is sargable and served by an index seek instead
    of three full clustered scans per run.
    """
    predicates = [f">= '{last_watermark_str}'"]
    if upper_bound_str is not None:
        predicates.append(f"<= '{upper_bound_str}'")
    obs_where = "".join(f" AND o.[dw_timestamp_effective] {p}" for p in predicates)
    qr_where = "".join(f" AND qr.[dw_timestamp_effective] {p}" for p in predicates)
    qri_where = "".join(f" AND qri.[dw_timestamp_effective] {p}" for p in predicates)

    return f"""
        IF OBJECT_ID(N'tempdb..#changed_resources') IS NOT NULL
            DROP TABLE #changed_resources;

        WITH changed_observation AS (
            SELECT
                CAST(N'Observation' AS NVARCHAR(50)) AS source_resource,
                o.[observation_id] AS source_resource_id,
                o.[dw_timestamp_effective] AS changed_at
            FROM [fhir].[Observation] o
            WHERE o.[element_system] = N'urn:dk:ifdb:sfi'
                {obs_where}
        ),
        changed_qr AS (
            SELECT
                CAST(N'QuestionnaireResponse' AS NVARCHAR(50)) AS source_resource,
                qr.[qr_id] AS source_resource_id,
                qr.[dw_timestamp_effective] AS changed_at
            FROM [fhir].[QuestionnaireResponse] qr
            WHERE 1=1
                {qr_where}

            UNION

            SELECT
                CAST(N'QuestionnaireResponse' AS NVARCHAR(50)) AS source_resource,
                qri.[qr_id] AS source_resource_id,
                qri.[dw_timestamp_effective] AS changed_at
            FROM [fhir].[QuestionnaireResponse_item] qri
            WHERE 1=1
                {qri_where}
        )
        SELECT
            source_resource,
            source_resource_id,
            MAX(changed_at) AS changed_at
        INTO #changed_resources
        FROM (
            SELECT * FROM changed_observation
            UNION ALL
            SELECT * FROM changed_qr
        ) x
        GROUP BY source_resource, source_resource_id;

        CREATE CLUSTERED INDEX [IX_changed_resources_SourceResourceId]
            ON #changed_resources ([source_resource], [source_resource_id]);
    """


_SFI_PROPS_PIVOT_COLUMNS = [
    "source_model_name",
    "source_model_version",
    "last_seen_in_version",
    "source_element_id",
    "source_element_name",
    "source_element_label",
    "sfi_path",
    "source_hierarchy_path",
    "source_group_path",
    "source_repetition_path",
    "klynge_niveau",
    "repetition_niveau",
    "raekke_type",
    "klynge_type",
    "klynge_navne",
    "klynge_ledetekster",
    "klynge_ledetekst",
]


def _build_qr_zero_datapoint_count_sql() -> str:
    """Count changed QuestionnaireResponse resources that yielded zero datapoints.

    Cheap post-apply follow-up signal for silent under-emission (e.g. an
    incomplete fhir.Questionnaire_item dropping QR items in the build INNER
    JOIN): both sides of the NOT EXISTS are index seeks, so this costs
    milliseconds even for large deltas. Legitimate zeros exist (QRs whose
    items carry no SFI elements), so the count is a monitoring signal with a
    tunable WARNING threshold, not a hard error.
    """
    return f"""
        SELECT COUNT(*) AS qr_zero_datapoints
        FROM #changed_resources AS cr
        WHERE cr.[source_resource] = N'QuestionnaireResponse'
          AND NOT EXISTS (
              SELECT 1
              FROM {_STORE_TABLE} AS s
              WHERE s.[source_resource] = cr.[source_resource]
                AND s.[source_resource_id] = cr.[source_resource_id]
          );
    """


def _build_sfi_props_pivot_sql() -> str:
    """Pre-pivot codesystem.sfi_properties into #sfi_props_pivot temp table.

    Replaces per-row OUTER APPLY (O(N) correlated subqueries on ~600k+ rows)
    with a single GROUP BY on ~5-10k distinct Code values, then hash-join.
    """
    pivot_cols = ",\n            ".join(
        f"MAX(CASE WHEN sp.[property_code] = N'{col}' THEN sp.[value] END) AS [{col}]"
        for col in _SFI_PROPS_PIVOT_COLUMNS
    )
    return f"""
        SET NOCOUNT ON;

        IF OBJECT_ID(N'tempdb..#sfi_props_pivot') IS NOT NULL
            DROP TABLE #sfi_props_pivot;

        SELECT
            sp.[code],
            {pivot_cols}
        INTO #sfi_props_pivot
        FROM [codesystem].[SFIProperties] AS sp
        GROUP BY sp.[code];

        CREATE UNIQUE CLUSTERED INDEX [IX_sfi_props_pivot_Code]
            ON #sfi_props_pivot ([code]);
    """


def _outer_select_columns() -> str:
    """Build outer SELECT column expressions for the apply wrapper."""
    columns = _refresh_columns()
    return ",\n                ".join(
        (
            "SYSUTCDATETIME() AS [refreshed_at]"
            if column == "refreshed_at"
            else (
                "COALESCE(\n"
                "                        TRY_CONVERT(DATETIME2(0), b.[occurred_at], 126),\n"
                "                        TRY_CONVERT(DATETIME2(0), b.[occurred_at], 121),\n"
                "                        TRY_CONVERT(DATETIME2(0), b.[occurred_at], 23)\n"
                "                    ) AS [occurred_at_dt]"
                if column == "occurred_at_dt"
                else f"b.[{column}]"
            )
        )
        for column in columns
    )


def _inline_obs_build_leg(resources_table: str) -> str:
    """Observation leg of inline SFI_datapoint build, scoped to a resources temp table."""
    return f"""
            SELECT
                LOWER(CONVERT(NVARCHAR(64), HASHBYTES('SHA2_256', CONVERT(NVARCHAR(4000),
                    CONCAT_WS(N'|',
                        N'Observation',
                        COALESCE(o.[observation_id], N''),
                        N'',
                        N'',
                        N'',
                        COALESCE(o.[element_code], N'')
                ))), 2)) AS datapoint_key,
                o.[observation_id] AS fhir_resource_id,
                o.[observation_id] AS source_resource_id,
                CAST(NULL AS NVARCHAR(255)) AS source_link_id,
                CAST(NULL AS NVARCHAR(100)) AS source_item_key,
                CAST(NULL AS NVARCHAR(10)) AS source_answer_index,
                COALESCE(o.[dw_timestamp_update], o.[dw_timestamp_insert])
                    AS source_last_updated,
                o.[ifdb_aktivitet_id],
                o.[ifdb_aktivitet_sfi_id],
                o.[patient_id],
                o.[encounter_id],
                COALESCE(o.[organization_id], e.[service_provider_id]) AS organization_id,
                o.[practitioner_id],
                o.[practitioner_display],
                CAST(N'Observation' AS NVARCHAR(50)) AS source_resource,
                o.[effective_date] AS occurred_at,
                COALESCE(
                    op.[source_model_name],
                    CASE
                        WHEN CHARINDEX(N'.', o.[element_code]) > 1
                        THEN LEFT(o.[element_code],
                                  CHARINDEX(N'.', o.[element_code]) - 1)
                        ELSE NULL
                    END
                ) AS source_model_name,
                COALESCE(op.[last_seen_in_version], op.[source_model_version])
                    AS source_model_version,
                op.[source_element_id],
                op.[source_element_name],
                COALESCE(op.[source_element_label], o.[element_display], sc.[display])
                    AS source_element_label,
                op.[sfi_path],
                op.[source_hierarchy_path],
                op.[source_group_path],
                op.[source_repetition_path],
                op.[klynge_niveau],
                op.[repetition_niveau],
                op.[raekke_type],
                op.[klynge_type],
                o.[klynge_valg_ledetekst],
                o.[element_code],
                COALESCE(o.[element_display], sc.[display]) AS element_display,
                CASE
                    WHEN o.[value_int] IS NOT NULL THEN N'integer'
                    WHEN o.[value_quantity] IS NOT NULL
                        AND NULLIF(LTRIM(RTRIM(o.[value_unit])), N'') IS NULL
                        THEN N'decimal'
                    WHEN o.[value_quantity] IS NOT NULL THEN N'quantity'
                    WHEN o.[value_dec] IS NOT NULL THEN N'decimal'
                    WHEN o.[value_bool] IS NOT NULL THEN N'bool'
                    WHEN o.[value_datetime] IS NOT NULL THEN N'datetime'
                    WHEN o.[value_coding_code] IS NOT NULL THEN N'coding'
                    WHEN o.[value_string] IS NOT NULL THEN N'string'
                    ELSE NULL
                END AS value_type,
                CASE
                    WHEN o.[value_int] IS NOT NULL
                        OR o.[value_dec] IS NOT NULL
                        OR NULLIF(LTRIM(RTRIM(o.[value_string])), N'') IS NOT NULL
                        OR o.[value_datetime] IS NOT NULL
                        OR o.[value_bool] IS NOT NULL
                        OR o.[value_quantity] IS NOT NULL
                        OR NULLIF(LTRIM(RTRIM(o.[value_coding_code])), N'') IS NOT NULL
                        OR NULLIF(LTRIM(RTRIM(o.[value_coding_display])), N'') IS NOT NULL
                    THEN CAST(1 AS BIT)
                    ELSE CAST(0 AS BIT)
                END AS has_value,
                o.[value_int],
                o.[value_dec],
                o.[value_string] AS value_text,
                o.[value_datetime],
                o.[value_bool],
                o.[value_quantity],
                o.[value_unit],
                o.[value_coding_code],
                o.[value_coding_display],
                o.[element_nummer],
                o.[klynge_id],
                o.[klynge_id_hierarki],
                o.[klynge_parent_id],
                o.[repetition_id],
                o.[element_kode],
                o.[element_original_kode],
                o.[element_administrativ_enhed_id],
                op.[klynge_navne],
                op.[klynge_ledetekster],
                op.[klynge_ledetekst],
                o.[repetition_id_hierarki],
                o.[opdateret_tid],
                o.[xml_status],
                o.[xml_status_text]
            FROM [fhir].[Observation] AS o
            INNER JOIN {resources_table} AS cr
                ON cr.[source_resource] = N'Observation'
               AND cr.[source_resource_id] = o.[observation_id]
            LEFT JOIN [fhir].[Encounter] AS e
                ON e.[encounter_id] = o.[encounter_id]
            LEFT JOIN [codesystem].[SFIConcept] AS sc
                ON sc.[code] = o.[element_code]
            LEFT JOIN #sfi_props_pivot AS op
                ON op.[code] = o.[element_code]
            WHERE o.[element_system] = N'urn:dk:ifdb:sfi'
    """


def _inline_qr_build_leg(resources_table: str) -> str:
    """QR leg of inline SFI_datapoint build, scoped to a resources temp table."""
    return f"""
            SELECT
                LOWER(CONVERT(NVARCHAR(64), HASHBYTES('SHA2_256', CONVERT(NVARCHAR(4000),
                    CONCAT_WS(N'|',
                        N'QuestionnaireResponse',
                        COALESCE(qri.[qr_id], N''),
                        COALESCE(qri.[link_id], N''),
                        COALESCE(qri.[item_key], N''),
                        COALESCE(qri.[answer_index], N''),
                        -- element_code is the SFI code, which is the QR item's
                        -- own link_id (Questionnaire/QR co-derive it via
                        -- generate_sfi_code). Hashing link_id keeps datapoint_key
                        -- byte-identical to the prior qi.[element_code] form.
                        COALESCE(qri.[link_id], N'')
                ))), 2)) AS datapoint_key,
                qr.[qr_id] AS fhir_resource_id,
                qr.[qr_id] AS source_resource_id,
                qri.[link_id] AS source_link_id,
                qri.[item_key] AS source_item_key,
                qri.[answer_index] AS source_answer_index,
                COALESCE(
                    qri.[dw_timestamp_update],
                    qr.[dw_timestamp_update],
                    qri.[dw_timestamp_insert],
                    qr.[dw_timestamp_insert]
                ) AS source_last_updated,
                qr.[source_aktivitet_id] AS ifdb_aktivitet_id,
                CAST(NULL AS NVARCHAR(255)) AS ifdb_aktivitet_sfi_id,
                qr.[patient_id],
                qr.[encounter_id],
                COALESCE(qr.[organization_id], e.[service_provider_id])
                    AS organization_id,
                qr.[practitioner_id],
                qr.[practitioner_display],
                CAST(N'QuestionnaireResponse' AS NVARCHAR(50)) AS source_resource,
                qr.[authored] AS occurred_at,
                COALESCE(
                    qp.[source_model_name],
                    qr.[source_model_name],
                    qref.[questionnaire_canonical]
                ) AS source_model_name,
                COALESCE(
                    qp.[last_seen_in_version],
                    qp.[source_model_version],
                    qr.[source_model_version],
                    qref.[questionnaire_version]
                ) AS source_model_version,
                qp.[source_element_id],
                qp.[source_element_name],
                COALESCE(
                    qp.[source_element_label],
                    sc.[display],
                    qri.[text]
                ) AS source_element_label,
                qp.[sfi_path],
                qp.[source_hierarchy_path],
                qp.[source_group_path],
                qp.[source_repetition_path],
                qp.[klynge_niveau],
                qp.[repetition_niveau],
                qp.[raekke_type],
                qp.[klynge_type],
                qri.[klynge_valg_ledetekst],
                qri.[link_id] AS element_code,
                COALESCE(sc.[display], qri.[text]) AS element_display,
                CASE
                    WHEN qri.[value_int] IS NOT NULL THEN N'integer'
                    WHEN qri.[value_quantity] IS NOT NULL THEN N'quantity'
                    WHEN qri.[value_dec] IS NOT NULL THEN N'decimal'
                    WHEN qri.[value_bool] IS NOT NULL THEN N'bool'
                    WHEN qri.[value_datetime] IS NOT NULL THEN N'datetime'
                    WHEN qri.[value_coding_code] IS NOT NULL THEN N'coding'
                    WHEN qri.[value_string] IS NOT NULL THEN N'string'
                    ELSE NULL
                END AS value_type,
                CASE
                    WHEN qri.[value_int] IS NOT NULL
                        OR qri.[value_dec] IS NOT NULL
                        OR NULLIF(LTRIM(RTRIM(qri.[value_string])), N'') IS NOT NULL
                        OR qri.[value_datetime] IS NOT NULL
                        OR qri.[value_bool] IS NOT NULL
                        OR qri.[value_quantity] IS NOT NULL
                        OR NULLIF(LTRIM(RTRIM(qri.[value_coding_code])), N'') IS NOT NULL
                        OR NULLIF(LTRIM(RTRIM(qri.[value_coding_display])), N'') IS NOT NULL
                    THEN CAST(1 AS BIT)
                    ELSE CAST(0 AS BIT)
                END AS has_value,
                qri.[value_int],
                qri.[value_dec],
                qri.[value_string] AS value_text,
                qri.[value_datetime],
                qri.[value_bool],
                qri.[value_quantity],
                qri.[value_unit],
                qri.[value_coding_code],
                qri.[value_coding_display],
                qri.[element_nummer],
                qri.[klynge_id],
                qri.[klynge_id_hierarki],
                qri.[klynge_parent_id],
                qri.[repetition_id],
                qri.[element_kode],
                qri.[element_original_kode],
                qri.[element_administrativ_enhed_id],
                qp.[klynge_navne],
                qp.[klynge_ledetekster],
                qp.[klynge_ledetekst],
                qri.[repetition_id_hierarki],
                qri.[opdateret_tid],
                qri.[xml_status],
                qri.[xml_status_text]
            FROM [fhir].[QuestionnaireResponse_item] AS qri
            INNER JOIN {resources_table} AS cr
                ON cr.[source_resource] = N'QuestionnaireResponse'
               AND cr.[source_resource_id] = qri.[qr_id]
            INNER JOIN [fhir].[QuestionnaireResponse] AS qr
                ON qr.[qr_id] = qri.[qr_id]
            LEFT JOIN [fhir].[Encounter] AS e
                ON e.[encounter_id] = qr.[encounter_id]
            OUTER APPLY (
                SELECT
                    COALESCE(
                        qr.[questionnaire_canonical],
                        CASE
                            WHEN CHARINDEX(N'|', qr.[questionnaire]) > 0
                            THEN LEFT(qr.[questionnaire],
                                      CHARINDEX(N'|', qr.[questionnaire]) - 1)
                            ELSE qr.[questionnaire]
                        END
                    ) AS questionnaire_canonical,
                    COALESCE(
                        qr.[questionnaire_version],
                        CASE
                            WHEN CHARINDEX(N'|', qr.[questionnaire]) > 0
                            THEN SUBSTRING(
                                qr.[questionnaire],
                                CHARINDEX(N'|', qr.[questionnaire]) + 1,
                                LEN(qr.[questionnaire])
                            )
                            ELSE NULL
                        END
                    ) AS questionnaire_version
            ) AS qref
            -- No INNER JOIN to fhir.Questionnaire_item. The model-level
            -- Questionnaire is assembled by accumulating observed activity
            -- items and is therefore structurally allowed to be incomplete;
            -- gating datapoints on it silently DROPS every QR answer whose
            -- template row is missing (and can fan-out duplicate when the
            -- template holds duplicate (link_id,item_key)). The only fields the
            -- join provided -- element_code, element_display, element_system --
            -- are all derivable from the QR item itself: element_code IS the SFI
            -- code == qri.link_id; display falls back to the SFI catalog/qri.text;
            -- and every QuestionnaireResponse here is SFI-sourced (single writer
            -- = IFDB aktivitetsresultat). So we enrich via LEFT JOIN on the QR
            -- item's own link_id and never drop a clinical answer. Uncodeable
            -- items (empty link_id) are excluded and surfaced by the preflight
            -- guard rather than silently emitted.
            LEFT JOIN [codesystem].[SFIConcept] AS sc
                ON sc.[code] = qri.[link_id]
            LEFT JOIN #sfi_props_pivot AS qp
                ON qp.[code] = qri.[link_id]
            WHERE qri.[link_id] <> N''
    """


def _build_number_changed_resources_sql() -> str:
    """Add row_id to #changed_resources for batched iteration, in source-date order."""
    return f"""
        SET NOCOUNT ON;

        IF OBJECT_ID(N'tempdb..#changed_numbered') IS NOT NULL
            DROP TABLE #changed_numbered;

        {_part.changed_numbered_sql("#changed_resources", "#changed_numbered")}

        CREATE CLUSTERED INDEX [IX_changed_numbered_RowId]
            ON #changed_numbered ([row_id]);

        CREATE NONCLUSTERED INDEX [IX_changed_numbered_SourceResourceId]
            ON #changed_numbered ([source_resource], [source_resource_id]);

        SELECT COUNT(*) AS total_resources FROM #changed_numbered;
    """


def _plain_insert_tail(insert_columns: str, batch_select_sql: str) -> str:
    """Hale til en portions-batch uden partitions-routing: INSERT direkte i storen."""
    return f"""
        INSERT INTO {_STORE_TABLE} (
            {insert_columns}
        )
        {batch_select_sql};

        DECLARE @inserted_rows BIGINT = @@ROWCOUNT;

        SELECT @deleted_rows AS deleted_rows, @inserted_rows AS inserted_rows;
    """


def _insert_tail(insert_columns: str, batch_select_sql: str, *, routed: bool) -> str:
    """Vælg hale: direkte INSERT (dagligt delta, indeks-frakobling) eller routing via
    arbejdstabellen (SWITCH-tilstand, se sfi_store_partitioning.routed_insert_sql)."""
    if routed:
        return _part.routed_insert_sql(
            insert_columns=insert_columns, batch_select_sql=batch_select_sql
        )
    return _plain_insert_tail(insert_columns, batch_select_sql)


def _build_inline_batch_apply_sql(batch_start: int, batch_end: int, *, routed: bool = False) -> str:
    """Build batch-scoped DELETE + INSERT using inline build with #sfi_props_pivot.

    Requires #changed_numbered and #sfi_props_pivot to exist in the session. With
    ``routed=True`` the batch also requires #empty_partitions (SWITCH mode) and
    returns four counters instead of two.
    """
    source_select = _outer_select_columns()
    insert_columns = _REFRESH_INSERT_COLUMNS
    obs_leg = _inline_obs_build_leg("#batch_resources")
    qr_leg = _inline_qr_build_leg("#batch_resources")

    batch_select_sql = f"""SELECT
            {source_select}
        FROM (
            {obs_leg}

            UNION ALL

            {qr_leg}
        ) AS b"""

    return f"""
        SET NOCOUNT ON;
        SET XACT_ABORT ON;

        IF OBJECT_ID(N'tempdb..#batch_resources') IS NOT NULL
            DROP TABLE #batch_resources;

        SELECT source_resource, source_resource_id
        INTO #batch_resources
        FROM #changed_numbered
        WHERE row_id BETWEEN {batch_start} AND {batch_end};

        CREATE CLUSTERED INDEX [IX_batch_resources_SourceResourceId]
            ON #batch_resources ([source_resource], [source_resource_id]);

        -- No explicit BEGIN/COMMIT here: the connection runs autocommit=False, so
        -- the DELETE+INSERT below execute in the implicit transaction and are made
        -- durable by the per-batch conn.commit() in the Python loop. That keeps each
        -- batch an independently durable unit (relieves transaction-log pressure)
        -- while the session-level applock spans all batches. An in-SQL
        -- BEGIN/COMMIT would merely nest under the implicit transaction (no real
        -- commit until the connection commits) and defeat the batching.
        -- Storen er en columnstore uden B-træ på ressource-id, så sletningen er en
        -- scanning; portionens datointerval afgrænser den til portionens måneder
        -- (partitions- og rækkegruppe-eliminering). Datorettelser i kilden samles op af
        -- afstemningen, der sletter uden dato.
        {_part.batch_date_window_sql("#batch_resources")}
        {_part.scoped_delete_sql(_STORE_TABLE, "#batch_resources")}
        {_insert_tail(insert_columns, batch_select_sql, routed=routed)}
    """


def _build_qr_sfi_preflight_sql() -> str:
    """Build SQL that checks QR -> SFI joinability for the current changed resources."""
    return """
        SET NOCOUNT ON;

        ;WITH changed_qr AS (
            SELECT cr.[source_resource_id] AS qr_id
            FROM #changed_resources AS cr
            WHERE cr.[source_resource] = N'QuestionnaireResponse'
        ),
        qr_key AS (
            SELECT
                qr.[qr_id],
                qr.[questionnaire],
                qr.[questionnaire_canonical],
                qr.[questionnaire_version],
                COALESCE(qr.[questionnaire_canonical], parsed.[questionnaire_canonical])
                    AS effective_questionnaire_canonical,
                COALESCE(qr.[questionnaire_version], parsed.[questionnaire_version])
                    AS effective_questionnaire_version,
                CASE
                    WHEN qr.[questionnaire] IS NOT NULL
                     AND qr.[questionnaire_canonical] IS NULL THEN 1
                    ELSE 0
                END AS missing_canonical,
                CASE
                    WHEN qr.[questionnaire] IS NOT NULL
                     AND CHARINDEX(N'|', qr.[questionnaire]) > 0
                     AND qr.[questionnaire_version] IS NULL THEN 1
                    ELSE 0
                END AS missing_version_when_reference_is_versioned,
                CASE
                    WHEN qr.[questionnaire] IS NOT NULL
                     AND (
                        qr.[questionnaire_canonical] IS NULL
                        OR (
                            CHARINDEX(N'|', qr.[questionnaire]) > 0
                            AND qr.[questionnaire_version] IS NULL
                        )
                     ) THEN 1
                    ELSE 0
                END AS fallback_key_usage
            FROM changed_qr AS cq
            INNER JOIN [fhir].[QuestionnaireResponse] AS qr
                ON qr.[qr_id] = cq.[qr_id]
            OUTER APPLY (
                SELECT
                    CASE
                        WHEN qr.[questionnaire] IS NULL THEN NULL
                        WHEN CHARINDEX(N'|', qr.[questionnaire]) > 0
                            THEN LEFT(qr.[questionnaire], CHARINDEX(N'|', qr.[questionnaire]) - 1)
                        ELSE qr.[questionnaire]
                    END AS questionnaire_canonical,
                    CASE
                        WHEN qr.[questionnaire] IS NULL THEN NULL
                        WHEN CHARINDEX(N'|', qr.[questionnaire]) > 0
                            THEN SUBSTRING(
                                qr.[questionnaire],
                                CHARINDEX(N'|', qr.[questionnaire]) + 1,
                                LEN(qr.[questionnaire])
                            )
                        ELSE NULL
                    END AS questionnaire_version
            ) AS parsed
        ),
        qri_scope AS (
            SELECT
                qri.[qr_id],
                qri.[link_id],
                qri.[item_key],
                qri.[answer_index],
                qk.[effective_questionnaire_canonical],
                qk.[effective_questionnaire_version]
            FROM [fhir].[QuestionnaireResponse_item] AS qri
            INNER JOIN qr_key AS qk
                ON qk.[qr_id] = qri.[qr_id]
        ),
        qri_dq AS (
            SELECT
                qri.[qr_id],
                qri.[link_id],
                qri.[item_key],
                qri.[answer_index],
                CASE
                    WHEN EXISTS (
                        SELECT 1
                        FROM [fhir].[Questionnaire_item] AS qi
                        WHERE qi.[questionnaire_url] = qri.[effective_questionnaire_canonical]
                          AND (
                                qi.[questionnaire_version] = qri.[effective_questionnaire_version]
                                OR (
                                    qi.[questionnaire_version] IS NULL
                                    AND qri.[effective_questionnaire_version] IS NULL
                                )
                          )
                          AND qi.[link_id] = qri.[link_id]
                          AND qi.[item_key] = qri.[item_key]
                    ) THEN 1
                    ELSE 0
                END AS joins_questionnaire_item,
                CASE
                    WHEN EXISTS (
                        SELECT 1
                        FROM [fhir].[Questionnaire_item] AS qi
                        WHERE qi.[questionnaire_url] = qri.[effective_questionnaire_canonical]
                          AND (
                                qi.[questionnaire_version] = qri.[effective_questionnaire_version]
                                OR (
                                    qi.[questionnaire_version] IS NULL
                                    AND qri.[effective_questionnaire_version] IS NULL
                                )
                          )
                          AND qi.[link_id] = qri.[link_id]
                          AND qi.[item_key] = qri.[item_key]
                          AND qi.[element_system] = N'urn:dk:ifdb:sfi'
                    ) THEN 1
                    ELSE 0
                END AS joins_sfi_questionnaire_item
            FROM qri_scope AS qri
        )
        SELECT
            (SELECT COUNT(*) FROM changed_qr) AS qr_changed_resources,
            (SELECT COUNT(*) FROM qr_key) AS qr_total,
            (SELECT COUNT(*) FROM qr_key WHERE [questionnaire] IS NOT NULL)
                AS qr_with_questionnaire,
            (SELECT COALESCE(SUM([missing_canonical]), 0) FROM qr_key)
                AS qr_missing_canonical,
            (SELECT COUNT(*) FROM qr_key WHERE CHARINDEX(N'|', [questionnaire]) > 0)
                AS qr_versioned_reference_count,
            (SELECT COALESCE(SUM([missing_version_when_reference_is_versioned]), 0)
             FROM qr_key)
                AS qr_missing_version_when_reference_is_versioned,
            (
                SELECT COUNT(*)
                FROM (
                    SELECT DISTINCT
                        qk.[effective_questionnaire_canonical],
                        qk.[effective_questionnaire_version]
                    FROM qr_key AS qk
                    WHERE qk.[effective_questionnaire_canonical] IS NOT NULL
                ) AS qr_ref
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM [fhir].[Questionnaire] AS q
                    WHERE q.[url] = qr_ref.[effective_questionnaire_canonical]
                      AND (
                            q.[version] = qr_ref.[effective_questionnaire_version]
                            OR (
                                q.[version] IS NULL
                                AND qr_ref.[effective_questionnaire_version] IS NULL
                            )
                      )
                )
            ) AS qr_questionnaire_reference_without_questionnaire,
            (SELECT COUNT(*) FROM qri_scope) AS qri_total,
            (SELECT COUNT(*) FROM qri_scope WHERE [link_id] IS NULL OR [link_id] = N'')
                AS qri_without_link_id,
            (SELECT COALESCE(SUM([joins_questionnaire_item]), 0) FROM qri_dq)
                AS qri_joinable_to_questionnaire_item,
            (SELECT COALESCE(SUM([joins_sfi_questionnaire_item]), 0) FROM qri_dq)
                AS qri_sfi_joinable,
            (SELECT COUNT(DISTINCT [qr_id]) FROM qri_dq WHERE [joins_sfi_questionnaire_item] = 1)
                AS qri_sfi_joinable_distinct_resources,
            (SELECT COALESCE(SUM([fallback_key_usage]), 0) FROM qr_key)
                AS qr_fallback_key_usage;
    """


def _build_reconciliation_qr_gap_sql() -> str:
    """Full-scope QR -> SFI join-gap check for the reconciliation/full-load path.

    Reconciliation has no #changed_resources to scope to, so this is a single
    set-based LEFT JOIN over ALL QuestionnaireResponse_item rows, mirroring the
    SFI_datapoint_build QR-leg join exactly (url+version+link_id+item_key,
    element_system='urn:dk:ifdb:sfi'). Returns the same three fields the
    incremental preflight feeds to _validate_qr_preflight_stats so the gap is
    evaluated by one shared rule. One hash/merge join, not per-row EXISTS.
    """
    return """
        SET NOCOUNT ON;

        ;WITH qr_key AS (
            SELECT
                qr.[qr_id],
                COALESCE(
                    qr.[questionnaire_canonical],
                    CASE
                        WHEN CHARINDEX(N'|', qr.[questionnaire]) > 0
                        THEN LEFT(qr.[questionnaire], CHARINDEX(N'|', qr.[questionnaire]) - 1)
                        ELSE qr.[questionnaire]
                    END
                ) AS effective_questionnaire_canonical,
                COALESCE(
                    qr.[questionnaire_version],
                    CASE
                        WHEN CHARINDEX(N'|', qr.[questionnaire]) > 0
                        THEN SUBSTRING(
                            qr.[questionnaire],
                            CHARINDEX(N'|', qr.[questionnaire]) + 1,
                            LEN(qr.[questionnaire])
                        )
                        ELSE NULL
                    END
                ) AS effective_questionnaire_version
            FROM [fhir].[QuestionnaireResponse] AS qr
        )
        SELECT
            COUNT_BIG(*) AS qri_total,
            COALESCE(SUM(CASE WHEN qi.[item_key] IS NOT NULL THEN 1 ELSE 0 END), 0)
                AS qri_sfi_joinable,
            COALESCE(SUM(CASE WHEN qri.[link_id] IS NULL OR qri.[link_id] = N''
                              THEN 1 ELSE 0 END), 0)
                AS qri_without_link_id
        FROM [fhir].[QuestionnaireResponse_item] AS qri
        INNER JOIN qr_key AS qk
            ON qk.[qr_id] = qri.[qr_id]
        LEFT JOIN [fhir].[Questionnaire_item] AS qi
            ON qi.[questionnaire_url] = qk.[effective_questionnaire_canonical]
           AND (
                qi.[questionnaire_version] = qk.[effective_questionnaire_version]
                OR (
                    qi.[questionnaire_version] IS NULL
                    AND qk.[effective_questionnaire_version] IS NULL
                )
           )
           AND qi.[link_id] = qri.[link_id]
           AND qi.[item_key] = qri.[item_key]
           AND qi.[element_system] = N'urn:dk:ifdb:sfi';
    """


def _build_reconciliation_setup_sql() -> str:
    """Build SQL that creates #reconcile_resources and returns total resource count.

    Reconciliation considers all current build sources *and* existing store
    resources so orphaned store rows are deleted.
    """
    return f"""
        SET NOCOUNT ON;
        SET XACT_ABORT ON;

        IF OBJECT_ID(N'tempdb..#reconcile_resources') IS NOT NULL
            DROP TABLE #reconcile_resources;

        WITH current_observation AS (
            SELECT
                CAST(N'Observation' AS NVARCHAR(50)) AS source_resource,
                o.[observation_id] AS source_resource_id,
                COALESCE(o.[dw_timestamp_update], o.[dw_timestamp_insert]) AS changed_at
            FROM [fhir].[Observation] AS o
            WHERE o.[element_system] = N'urn:dk:ifdb:sfi'
        ),
        current_qr AS (
            SELECT
                CAST(N'QuestionnaireResponse' AS NVARCHAR(50)) AS source_resource,
                qr.[qr_id] AS source_resource_id,
                COALESCE(qr.[dw_timestamp_update], qr.[dw_timestamp_insert]) AS changed_at
            FROM [fhir].[QuestionnaireResponse] AS qr

            UNION

            SELECT
                CAST(N'QuestionnaireResponse' AS NVARCHAR(50)) AS source_resource,
                qri.[qr_id] AS source_resource_id,
                COALESCE(qri.[dw_timestamp_update], qri.[dw_timestamp_insert]) AS changed_at
            FROM [fhir].[QuestionnaireResponse_item] AS qri
        ),
        existing_store AS (
            SELECT
                tgt.[source_resource],
                tgt.[source_resource_id],
                MAX(tgt.[source_last_updated]) AS changed_at
            FROM {_STORE_TABLE} AS tgt
            WHERE tgt.[source_resource_id] IS NOT NULL
            GROUP BY tgt.[source_resource], tgt.[source_resource_id]
        ),
        all_resources AS (
            SELECT * FROM current_observation
            UNION ALL
            SELECT * FROM current_qr
            UNION ALL
            SELECT * FROM existing_store
        ),
        grouped_resources AS (
            SELECT
                source_resource,
                source_resource_id,
                MAX(changed_at) AS changed_at
            FROM all_resources
            WHERE source_resource_id IS NOT NULL
            GROUP BY source_resource, source_resource_id
        )
        SELECT
            ROW_NUMBER() OVER (ORDER BY source_resource, source_resource_id) AS row_id,
            source_resource,
            source_resource_id,
            changed_at
        INTO #reconcile_resources
        FROM grouped_resources;

        CREATE CLUSTERED INDEX [IX_reconcile_resources_RowId]
            ON #reconcile_resources ([row_id]);

        CREATE NONCLUSTERED INDEX [IX_reconcile_resources_SourceResourceId]
            ON #reconcile_resources ([source_resource], [source_resource_id]);

        SELECT COUNT_BIG(*) AS total_resources
        FROM #reconcile_resources;
    """


def _build_reconciliation_batch_sql(
    batch_start: int, batch_end: int, *, routed: bool = False
) -> str:
    """Build SQL for a single reconciliation batch (DELETE + INSERT for a row_id range).

    ``routed=True`` routes rows for empty partitions through the work table (SWITCH
    mode) and returns four counters instead of two.
    """
    columns = _refresh_columns()
    source_select = ",\n                    ".join(
        (
            "SYSUTCDATETIME() AS [refreshed_at]"
            if column == "refreshed_at"
            else (
                "COALESCE(\n"
                "                            TRY_CONVERT(DATETIME2(0), b.[occurred_at], 126),\n"
                "                            TRY_CONVERT(DATETIME2(0), b.[occurred_at], 121),\n"
                "                            TRY_CONVERT(DATETIME2(0), b.[occurred_at], 23)\n"
                "                        ) AS [occurred_at_dt]"
                if column == "occurred_at_dt"
                else f"b.[{column}]"
            )
        )
        for column in columns
    )

    batch_select_sql = f"""SELECT
            {source_select}
        FROM {_BUILD_VIEW} AS b
        INNER JOIN #batch_resources AS br
            ON br.[source_resource] = b.[source_resource]
           AND br.[source_resource_id] = b.[source_resource_id]"""

    return f"""
        SET NOCOUNT ON;
        SET XACT_ABORT ON;

        IF OBJECT_ID(N'tempdb..#batch_resources') IS NOT NULL
            DROP TABLE #batch_resources;

        SELECT
            source_resource,
            source_resource_id
        INTO #batch_resources
        FROM #reconcile_resources
        WHERE row_id BETWEEN {batch_start} AND {batch_end};

        CREATE CLUSTERED INDEX [IX_batch_resources_SourceResourceId]
            ON #batch_resources ([source_resource], [source_resource_id]);

        -- No explicit BEGIN/COMMIT: autocommit=False means this DELETE+INSERT runs
        -- in the implicit transaction, committed per-batch by conn.commit() in the
        -- Python loop, so each reconciliation batch is independently durable.
        -- Afstemningen sletter UDEN datointerval (scanning af hele storen pr. portion):
        -- det er opsamlingen af rækker, hvis kildedato er rettet siden den daglige sti.
        DELETE tgt
        FROM {_STORE_TABLE} AS tgt
        INNER JOIN #batch_resources AS br
            ON br.[source_resource] = tgt.[source_resource]
           AND br.[source_resource_id] = tgt.[source_resource_id];

        DECLARE @deleted_rows BIGINT = @@ROWCOUNT;
        {_insert_tail(_REFRESH_INSERT_COLUMNS, batch_select_sql, routed=routed)}
    """


def _ensure_store_table_exists(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
) -> None:
    with mssql_target_dso.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute("SELECT OBJECT_ID(N'[fhir].[SFI_datapoint_store]', N'U')")
            row = cursor.fetchone()
            if row and row[0]:
                return
        finally:
            cursor.close()

    context.log.warning("fhir.SFI_datapoint_store is missing; bootstrapping from DSO FHIR DDL.")
    execute_sql_file(mssql_target_dso, _STORE_DDL_FILE, context)


def _is_store_missing_error(error: Exception) -> bool:
    message = str(error)
    return "SFI_datapoint_store" in message and "Cannot find the object" in message


def _fetch_single_row_result(cursor: Any, *, result_name: str) -> Any:
    """Return one row from the first tabular result set on the cursor.

    mssql-python can expose intermediate non-tabular results in multi-statement
    batches (e.g. rowcount/status messages). This helper advances via nextset()
    until a tabular result is available.
    """
    nextset = getattr(cursor, "nextset", None)

    while True:
        if getattr(cursor, "description", None):
            row = cursor.fetchone()
            if row is None:
                raise RuntimeError(f"Expected one row from {result_name}, but result set was empty")
            return row

        if nextset is None:
            break

        has_more = nextset()
        if not has_more:
            break

    raise RuntimeError(
        f"Could not locate tabular result set for {result_name}; "
        "driver returned no active result set"
    )


_QR_PREFLIGHT_COLUMNS = [
    "qr_changed_resources",
    "qr_total",
    "qr_with_questionnaire",
    "qr_missing_canonical",
    "qr_versioned_reference_count",
    "qr_missing_version_when_reference_is_versioned",
    "qr_questionnaire_reference_without_questionnaire",
    "qri_total",
    "qri_without_link_id",
    "qri_joinable_to_questionnaire_item",
    "qri_sfi_joinable",
    "qri_sfi_joinable_distinct_resources",
    "qr_fallback_key_usage",
]


def _row_to_qr_preflight_stats(row: Any) -> dict[str, int]:
    return {column: int(row[index] or 0) for index, column in enumerate(_QR_PREFLIGHT_COLUMNS)}


def _validate_qr_preflight_stats(stats: dict[str, int]) -> list[str]:
    """Return FATAL QR data-quality issues that would break the no-loss/no-dup
    invariant.

    Since the SFI_datapoint_build QR leg stopped gating on fhir.Questionnaire_item
    (element_code is the QR item's own link_id), an incomplete Questionnaire
    template no longer drops datapoints. The QR -> Questionnaire_item join gap is
    therefore an *advisory* completeness metric (logged by the caller), NOT a
    fatal error.

    What stays fatal is anything that means a clinical answer cannot be placed
    exactly once:
      - a QR item with no SFI code (empty/NULL link_id): the build excludes it
        (WHERE link_id <> ''), so passing it silently would be lost data;
      - a changed QR row whose questionnaire reference is malformed/unresolvable.
    Duplication is enforced independently by the
    UX_FHIR_SFI_datapoint_store_DatapointKey unique index, which fails the load
    loudly on any duplicate datapoint grain.
    """
    errors: list[str] = []

    qr_missing_canonical = stats.get("qr_missing_canonical", 0)
    if qr_missing_canonical > 0:
        errors.append(
            f"{qr_missing_canonical} changed QR rows with questionnaire "
            "are missing questionnaire_canonical"
        )

    qr_missing_version = stats.get("qr_missing_version_when_reference_is_versioned", 0)
    if qr_missing_version > 0:
        errors.append(
            f"{qr_missing_version} changed QR rows "
            "have a versioned questionnaire reference but missing questionnaire_version"
        )

    qr_missing_questionnaire = stats.get("qr_questionnaire_reference_without_questionnaire", 0)
    if qr_missing_questionnaire > 0:
        errors.append(
            f"{qr_missing_questionnaire} changed QR "
            "questionnaire references do not exist in fhir.Questionnaire"
        )

    # Uncodeable items: a changed QR item with an empty/NULL link_id has no SFI
    # code, so the build excludes it (WHERE link_id <> ''). link_id is the
    # generate_sfi_code output and is structurally never empty for a real SFI
    # item (it falls back to '_fb_*'), so an empty one is a genuine defect that
    # would silently drop a clinical answer -> fail loudly.
    qri_uncodeable = stats.get("qri_without_link_id", 0)
    if qri_uncodeable > 0:
        errors.append(
            f"{qri_uncodeable} changed QR items have no SFI link_id (empty/NULL) "
            "and cannot be coded; the build excludes them, which would silently "
            "drop those clinical answers"
        )

    return errors


def _qr_preflight_mode() -> str:
    """Resolve the QR -> SFI preflight mode.

    Defaults to 'fail' so the pipeline is safe WITHOUT any environment override:
    a per-item join gap that the build INNER JOIN would otherwise silently drop
    aborts the run *before* the DELETE (incl. the partial case). In a healthy
    pipeline the gap is structurally zero — Questionnaire_item is synced before
    the refresh (asset deps) and the QR item link_id/item_key and the
    Questionnaire_item element_code are co-derived from the same source row by
    the same generate_sfi_code — so 'fail' only fires on genuine incompleteness.
    Operators may set SFI_DATAPOINT_QR_PREFLIGHT_MODE=warn (report but continue,
    e.g. an exploratory historical pass) or =skip (opt out entirely).
    """
    mode = os.getenv(_QR_PREFLIGHT_MODE_ENV, _QR_PREFLIGHT_MODE_FAIL).strip().lower()
    if mode == _QR_PREFLIGHT_MODE_SKIP:
        return _QR_PREFLIGHT_MODE_SKIP
    if mode == _QR_PREFLIGHT_MODE_WARN:
        return _QR_PREFLIGHT_MODE_WARN
    return _QR_PREFLIGHT_MODE_FAIL


def _qr_zero_warn_threshold(context: dg.AssetExecutionContext) -> int:
    raw_value = os.getenv(_QR_ZERO_WARN_THRESHOLD_ENV)
    if raw_value is None or raw_value.strip() == "":
        return _DEFAULT_QR_ZERO_WARN_THRESHOLD

    try:
        value = int(raw_value)
    except ValueError:
        context.log.warning(
            "Invalid %s=%r; using default threshold %d.",
            _QR_ZERO_WARN_THRESHOLD_ENV,
            raw_value,
            _DEFAULT_QR_ZERO_WARN_THRESHOLD,
        )
        return _DEFAULT_QR_ZERO_WARN_THRESHOLD

    return max(value, 0)


def _reconciliation_batch_size(context: dg.AssetExecutionContext) -> int:
    raw_value = os.getenv(_RECONCILIATION_BATCH_SIZE_ENV)
    if raw_value is None or raw_value.strip() == "":
        return _DEFAULT_RECONCILIATION_BATCH_SIZE

    try:
        value = int(raw_value)
    except ValueError:
        context.log.warning(
            "Invalid %s=%r; using default batch size %d.",
            _RECONCILIATION_BATCH_SIZE_ENV,
            raw_value,
            _DEFAULT_RECONCILIATION_BATCH_SIZE,
        )
        return _DEFAULT_RECONCILIATION_BATCH_SIZE

    if value <= 0:
        context.log.warning(
            "Invalid %s=%r; using default batch size %d.",
            _RECONCILIATION_BATCH_SIZE_ENV,
            raw_value,
            _DEFAULT_RECONCILIATION_BATCH_SIZE,
        )
        return _DEFAULT_RECONCILIATION_BATCH_SIZE

    return value


def _incremental_batch_size(context: dg.AssetExecutionContext) -> int:
    raw_value = os.getenv(_INCREMENTAL_BATCH_SIZE_ENV)
    if raw_value is None or raw_value.strip() == "":
        return _DEFAULT_INCREMENTAL_BATCH_SIZE

    try:
        value = int(raw_value)
    except ValueError:
        context.log.warning(
            "Invalid %s=%r; using default batch size %d.",
            _INCREMENTAL_BATCH_SIZE_ENV,
            raw_value,
            _DEFAULT_INCREMENTAL_BATCH_SIZE,
        )
        return _DEFAULT_INCREMENTAL_BATCH_SIZE

    if value <= 0:
        context.log.warning(
            "Invalid %s=%r; using default batch size %d.",
            _INCREMENTAL_BATCH_SIZE_ENV,
            raw_value,
            _DEFAULT_INCREMENTAL_BATCH_SIZE,
        )
        return _DEFAULT_INCREMENTAL_BATCH_SIZE

    return value


def _run_tags(context: Any) -> dict[str, str]:
    """Run-tags fra konteksten, eller tom dict for attrapper uden run."""
    run = getattr(context, "run", None)
    tags = getattr(run, "tags", None)
    return dict(tags) if isinstance(tags, dict) else {}


def _backfill_index_mode(context: Any = None) -> str:
    """Backfill-indeks-tilstand: run-tag før miljø; auto (default), always eller never."""
    raw = (
        (
            _run_tags(context).get(_BACKFILL_INDEX_MODE_TAG)
            or os.environ.get(_BACKFILL_INDEX_MODE_ENV)
            or _BACKFILL_INDEX_MODE_AUTO
        )
        .strip()
        .lower()
    )
    if raw not in (
        _BACKFILL_INDEX_MODE_AUTO,
        _BACKFILL_INDEX_MODE_ALWAYS,
        _BACKFILL_INDEX_MODE_NEVER,
    ):
        return _BACKFILL_INDEX_MODE_AUTO
    return raw


def _backfill_min_resources(context: Any = None) -> int:
    raw = _run_tags(context).get(_BACKFILL_MIN_RESOURCES_TAG) or os.environ.get(
        _BACKFILL_MIN_RESOURCES_ENV
    )
    if raw is None or not raw.strip():
        return _DEFAULT_BACKFILL_MIN_RESOURCES
    try:
        return max(1, int(raw))
    except ValueError:
        return _DEFAULT_BACKFILL_MIN_RESOURCES


def _should_disable_indexes_for_backfill(changed_resources: int, context: Any = None) -> bool:
    """Afgør om kørslen er et backfill-vindue, hvor indeksvedligeholdelse pr. række
    koster mere end én genopbygning bagefter.

    Mekanikken er målt: portionstiden i storens refresh steg fra 27 til 62 s inden
    for samme kørsel ved samme portionsstørrelse, fordi hver indsat række skal
    væves ind i fem stadigt større, ikke-stigende B-træer (56,9 GB indeks mod
    15,7 GB data). At bygge samme indeks bagefter er sekventielt og koster
    minutter. Den daglige delta er lille og beholder alle indeks, så aftagerne
    kan søge.
    """
    mode = _backfill_index_mode(context)
    if mode == _BACKFILL_INDEX_MODE_NEVER:
        return False
    if mode == _BACKFILL_INDEX_MODE_ALWAYS:
        return True
    return changed_resources >= _backfill_min_resources(context)


def _backfill_candidate_indexes_sql() -> str:
    """Nonclustered, ikke-unikke, ikke-PK B-træer på storen med deres disabled-status.

    Unikke indeks udelades, fordi de håndhæver entydighed under indlæsningen.
    """
    return f"""
        SELECT i.name, i.is_disabled
        FROM sys.indexes i
        WHERE i.object_id = OBJECT_ID(N'{_STORE_TABLE}')
          AND i.type = 2
          AND i.is_primary_key = 0
          AND i.is_unique = 0
          AND i.is_unique_constraint = 0
        ORDER BY i.name
    """


def _list_backfill_candidate_indexes(cursor: Any) -> list[tuple[str, bool]]:
    cursor.execute(_backfill_candidate_indexes_sql())
    return [
        (str(name), bool(is_disabled))
        for name, is_disabled in cursor.fetchall()
        if str(name) not in _BACKFILL_KEEP_INDEXES
    ]


def _list_disabled_indexes(cursor: Any) -> list[str]:
    """Alle nonclustered indeks på storen, der står slået fra."""
    cursor.execute(_part.nonclustered_indexes_sql(_STORE_TABLE))
    return [str(name) for name, is_disabled in cursor.fetchall() if is_disabled]


def _list_disabled_required_indexes(cursor: Any) -> list[str]:
    """Slåede-fra indeks på storen, som portionsløkken ikke kan undvære: de beholdte og
    de unikke. Alt andet håndteres af backfill-kandidatlogikken."""
    return [
        name
        for name in _list_disabled_indexes(cursor)
        if name in _BACKFILL_KEEP_INDEXES or name.startswith("UX_")
    ]


def _rebuild_indexes(cursor: Any, conn: Any, context: Any, names: list[str]) -> dict[str, int]:
    """Genopbyg de nævnte indeks ét ad gangen med commit og tid pr. indeks."""
    timings_ms: dict[str, int] = {}
    for name in names:
        started = time.monotonic_ns() // 1_000_000
        cursor.execute(f"ALTER INDEX [{name}] ON {_STORE_TABLE} REBUILD")
        conn.commit()
        timings_ms[name] = (time.monotonic_ns() // 1_000_000) - started
        context.log.info("Genopbyggede indeks [%s] på %d ms.", name, timings_ms[name])
    return timings_ms


class _BackfillIndexScope:
    """Slå storens brede indeks fra omkring portionsløkken i et backfill-vindue.

    Bruges som context manager INDEN FOR refresh-låsen. ``enter`` afgør ud fra
    antal ændrede ressourcer, om indeksene slås fra; ``exit`` genopbygger dem
    altid (også ved fejl), så storen aldrig efterlades uden indeks af en
    afsluttet kørsel. Efterlader en dræbt proces alligevel indeks slået fra,
    reparerer næste kørsel det: allerede deaktiverede indeks genopbygges ved
    indgang, medmindre kørslen selv går i backfill-tilstand.
    """

    def __init__(
        self,
        cursor: Any,
        conn: Any,
        context: Any,
        changed_resources: int,
        *,
        active: bool | None = None,
    ) -> None:
        self._cursor = cursor
        self._conn = conn
        self._context = context
        self._changed = changed_resources
        self._forced_active = active
        self.disabled: list[str] = []
        self.rebuilt_ms: dict[str, int] = {}
        self.active = False

    def __enter__(self) -> "_BackfillIndexScope":
        # Indeks, der ALDRIG må stå slået fra, når løkken starter: det unikke indeks
        # håndhæver entydigheden. En dræbt kørsel kan have efterladt det slået fra.
        required = _list_disabled_required_indexes(self._cursor)
        if required:
            self._context.log.warning(
                "Fandt %d påkrævede indeks slået fra på %s fra en afbrudt kørsel — genopbygger først: %s",
                len(required),
                _STORE_TABLE,
                ", ".join(required),
            )
            self.rebuilt_ms.update(
                _rebuild_indexes(self._cursor, self._conn, self._context, required)
            )
        candidates = _list_backfill_candidate_indexes(self._cursor)
        already_disabled = [name for name, disabled in candidates if disabled]
        if self._forced_active is None:
            self.active = _should_disable_indexes_for_backfill(self._changed, self._context)
        else:
            self.active = self._forced_active
        if not self.active:
            if already_disabled:
                self._context.log.warning(
                    "Fandt %d indeks slået fra på %s fra en afbrudt kørsel — genopbygger før refresh: %s",
                    len(already_disabled),
                    _STORE_TABLE,
                    ", ".join(already_disabled),
                )
                self.rebuilt_ms.update(
                    _rebuild_indexes(self._cursor, self._conn, self._context, already_disabled)
                )
            return self
        for name, disabled in candidates:
            if not disabled:
                self._cursor.execute(f"ALTER INDEX [{name}] ON {_STORE_TABLE} DISABLE")
            self.disabled.append(name)
        self._conn.commit()
        self._context.log.info(
            "Backfill-tilstand (%d ændrede ressourcer >= grænse): %d indeks slået fra på %s "
            "indtil portionsløkken er færdig: %s. Beholdt: %s.",
            self._changed,
            len(self.disabled),
            _STORE_TABLE,
            ", ".join(self.disabled) or "-",
            ", ".join(sorted(_BACKFILL_KEEP_INDEXES)),
        )
        return self

    def __exit__(self, exc_type, exc, tb) -> Literal[False]:
        if not self.disabled:
            return False
        if exc_type is not None:
            self._context.log.warning(
                "Portionsløkken fejlede — genopbygger %d indeks på %s før fejlen propagerer.",
                len(self.disabled),
                _STORE_TABLE,
            )
            try:
                self._conn.rollback()
            except Exception:  # noqa: BLE001 — oprydningen må ikke maskere den oprindelige fejl
                pass
        self.rebuilt_ms.update(
            _rebuild_indexes(self._cursor, self._conn, self._context, list(self.disabled))
        )
        self._context.log.info(
            "Genopbyggede %d indeks på %s på i alt %d ms.",
            len(self.disabled),
            _STORE_TABLE,
            sum(self.rebuilt_ms.values()),
        )
        return False


def _backfill_strategy(context: Any = None) -> str:
    """Ønsket backfill-strategi: run-tag før miljø; ukendt værdi giver auto."""
    raw = (
        (
            _run_tags(context).get(_BACKFILL_STRATEGY_TAG)
            or os.environ.get(_BACKFILL_STRATEGY_ENV)
            or _BACKFILL_STRATEGY_AUTO
        )
        .strip()
        .lower()
    )
    return raw if raw in _BACKFILL_STRATEGIES else _BACKFILL_STRATEGY_AUTO


def _repair_leftovers(cursor: Any, conn: Any, context: Any) -> None:
    """Rækker i arbejdstabellen fra en dræbt kørsel er aldrig blevet synlige; tømmes.
    Efterslæbere i holdetabellen mangler i storen; de lægges tilbage."""
    if _part.table_exists(cursor, _part.WORK_TABLE):
        _part.prepare_work_table(cursor, conn, context.log)
    if _part.table_exists(cursor, _part.LEFTOVER_TABLE):
        _part.restore_all_leftovers(
            cursor, conn, context.log, insert_columns=_REFRESH_INSERT_COLUMNS
        )


def _resolve_backfill_strategy(
    cursor: Any,
    context: Any,
    *,
    total_resources: int,
    numbered_table: str,
) -> tuple[str, dict[str, Any]]:
    """Afgør, hvordan portionsløkken håndterer et backfill-vindue.

    Porten er den samme som hidtil (antal ændrede ressourcer >= grænse, med
    run-tags). Er den lukket, sker intet særligt. Er den åben, vælges mellem
    SWITCH-stien og indeks-frakobling: SWITCH kræver en partitioneret store og et
    vindue, der overvejende rammer tomme partitioner (stikprøve). En genkørsel af et
    allerede indlæst vindue rammer kun fyldte partitioner og får frakobling.
    """
    requested = _backfill_strategy(context)
    probe: dict[str, Any] = {"requested": requested}
    gate_open = _should_disable_indexes_for_backfill(total_resources, context)
    if requested == _BACKFILL_STRATEGY_NONE or (
        requested == _BACKFILL_STRATEGY_AUTO and not gate_open
    ):
        return _BACKFILL_STRATEGY_NONE, probe
    if requested == _BACKFILL_STRATEGY_DISABLE:
        return _BACKFILL_STRATEGY_DISABLE, probe

    partitioned = _part.table_is_partitioned(cursor)
    probe["store_partitioned"] = partitioned
    if not partitioned:
        if requested == _BACKFILL_STRATEGY_SWITCH:
            context.log.warning(
                "Strategi 'switch' forlangt, men %s er ikke partitioneret — bruger indeks-frakobling.",
                _STORE_TABLE,
            )
        return _BACKFILL_STRATEGY_DISABLE, probe
    if not _part.table_exists(cursor, _part.WORK_TABLE) or not _part.table_exists(
        cursor, _part.LEFTOVER_TABLE
    ):
        context.log.warning(
            "Arbejdstabellen %s eller holdetabellen %s mangler — kør DSO-infrastrukturjobbet; "
            "bruger indeks-frakobling.",
            _part.WORK_TABLE,
            _part.LEFTOVER_TABLE,
        )
        return _BACKFILL_STRATEGY_DISABLE, probe

    cursor.execute(_part.empty_partitions_temp_sql(_STORE_TABLE))
    empty = int(_fetch_single_row_result(cursor, result_name="empty partitions")[0])
    probe["empty_partitions"] = empty
    if requested == _BACKFILL_STRATEGY_SWITCH:
        return _BACKFILL_STRATEGY_SWITCH, probe

    cursor.execute(_part.probe_empty_share_sql(numbered_table, total_resources))
    sampled, in_empty = _fetch_single_row_result(cursor, result_name="empty-share probe")
    sampled = int(sampled or 0)
    in_empty = int(in_empty or 0)
    share = (in_empty / sampled) if sampled else 0.0
    probe.update({"probe_sampled": sampled, "probe_in_empty": in_empty, "probe_share": share})
    chosen = (
        _BACKFILL_STRATEGY_SWITCH
        if share >= _part.SWITCH_MIN_EMPTY_SHARE
        else _BACKFILL_STRATEGY_DISABLE
    )
    context.log.info(
        "Backfill-strategi %s: %d ændrede ressourcer, %d tomme partitioner, stikprøve %d/%d "
        "(%.0f %%) i tomme partitioner (grænse %.0f %%).",
        chosen,
        total_resources,
        empty,
        in_empty,
        sampled,
        share * 100,
        _part.SWITCH_MIN_EMPTY_SHARE * 100,
    )
    return chosen, probe


class _ApplyTotals:
    """Tællere fra portionsløkken."""

    def __init__(self) -> None:
        self.deleted = 0
        self.inserted = 0
        self.batches = 0
        self.work_rows = 0
        self.store_rows = 0


def _run_apply_loop(
    cursor: Any,
    conn: Any,
    context: Any,
    *,
    total_resources: int,
    batch_size: int,
    build_batch_sql: Any,
    routed: bool,
    switch_scope: Any = None,
) -> _ApplyTotals:
    """Kør DELETE+INSERT-portionerne med commit pr. portion (se kommentaren i den
    første kalder). ``routed`` giver batches med fire tællere (SWITCH-tilstand)."""
    totals = _ApplyTotals()
    total_batches = (total_resources + batch_size - 1) // batch_size
    batch_start = 1
    while batch_start <= total_resources:
        batch_end = batch_start + batch_size - 1
        totals.batches += 1

        cursor.execute(build_batch_sql(batch_start, batch_end, routed=routed))
        batch_row = _fetch_single_row_result(cursor, result_name=f"batch {totals.batches} stats")
        batch_deleted = int(batch_row[0])
        batch_inserted = int(batch_row[1])
        totals.deleted += batch_deleted
        totals.inserted += batch_inserted
        if routed and len(batch_row) >= 4:
            work_rows, store_rows = int(batch_row[2]), int(batch_row[3])
            totals.work_rows += work_rows
            totals.store_rows += store_rows
            if switch_scope is not None:
                switch_scope.note_batch(work_rows, store_rows)

        # Commit each batch independently. The connection runs autocommit=False,
        # so without this every batch would nest in one outer transaction and the
        # log would never relieve (and a late failure would roll back all prior
        # batches). The session-level applock acquired by the caller spans these
        # commits. On failure the exception propagates before the DFM checkpoint
        # is set, so the next run reprocesses idempotently.
        conn.commit()

        context.log.info(
            "Batch %d/%d complete: deleted %d, inserted %d "
            "(cumulative: %d deleted, %d inserted%s).",
            totals.batches,
            total_batches,
            batch_deleted,
            batch_inserted,
            totals.deleted,
            totals.inserted,
            f", {totals.work_rows} via arbejdstabel" if routed else "",
        )

        batch_start = batch_end + 1
    return totals


def _apply_with_backfill_handling(
    cursor: Any,
    conn: Any,
    context: Any,
    *,
    total_resources: int,
    batch_size: int,
    build_batch_sql: Any,
    numbered_table: str,
) -> tuple[_ApplyTotals, dict[str, Any]]:
    """Portionsløkken inden for refresh-låsen, omgivet af den valgte backfill-håndtering.

    Returnerer tællerne og metadata om håndteringen. Fejl propagerer efter, at
    scopet har ryddet op (indeks genopbygget / arbejdstabel efterladt til næste
    kørsel), præcis som hidtil.
    """
    _repair_leftovers(cursor, conn, context)
    strategy, probe = _resolve_backfill_strategy(
        cursor, context, total_resources=total_resources, numbered_table=numbered_table
    )
    metadata: dict[str, Any] = {
        "backfill_strategy": strategy,
        "backfill_strategy_requested": probe.get("requested", _BACKFILL_STRATEGY_AUTO),
        "backfill_probe_empty_share": round(float(probe.get("probe_share", 0.0)), 3),
    }

    if strategy == _BACKFILL_STRATEGY_SWITCH:
        # SWITCH kræver identiske, AKTIVE indeks på begge sider; et indeks efterladt
        # slået fra af en dræbt frakoblingskørsel genopbygges derfor først.
        disabled = _list_disabled_indexes(cursor)
        if disabled:
            context.log.warning(
                "Fandt %d indeks slået fra på %s før SWITCH-tilstand — genopbygger: %s",
                len(disabled),
                _STORE_TABLE,
                ", ".join(disabled),
            )
            metadata["backfill_index_rebuild_before_ms"] = sum(
                _rebuild_indexes(cursor, conn, context, disabled).values()
            )
        switch_scope = _part.SwitchLoadScope(
            cursor,
            conn,
            context.log,
            insert_columns=_REFRESH_INSERT_COLUMNS,
            numbered_table=numbered_table,
        )
        with switch_scope:
            totals = _run_apply_loop(
                cursor,
                conn,
                context,
                total_resources=total_resources,
                batch_size=batch_size,
                build_batch_sql=build_batch_sql,
                routed=True,
                switch_scope=switch_scope,
            )
        metadata.update(switch_scope.report.as_metadata())
        metadata.update(
            {
                "backfill_index_mode": False,
                "backfill_indexes_disabled": 0,
                "backfill_index_rebuild_ms": 0,
            }
        )
        metadata["columnstore_reorganize_ms"] = _part.reorganize_columnstore(
            cursor, conn, context.log
        )
        return totals, metadata

    index_scope = _BackfillIndexScope(
        cursor,
        conn,
        context,
        total_resources,
        active=(strategy == _BACKFILL_STRATEGY_DISABLE),
    )
    with index_scope:
        totals = _run_apply_loop(
            cursor,
            conn,
            context,
            total_resources=total_resources,
            batch_size=batch_size,
            build_batch_sql=build_batch_sql,
            routed=False,
        )
    metadata.update(
        {
            "backfill_index_mode": index_scope.active,
            "backfill_indexes_disabled": len(index_scope.disabled),
            "backfill_index_rebuild_ms": sum(index_scope.rebuilt_ms.values()),
        }
    )
    # Slettede rækker og åbne deltastore-rækkegrupper ryddes efter hver kørsel, så
    # aftagerne ikke betaler for dem i scanningerne. Ikke-fatal.
    metadata["columnstore_reorganize_ms"] = _part.reorganize_columnstore(cursor, conn, context.log)
    return totals, metadata


def _apply_under_refresh_lock(
    cursor: Any,
    conn: Any,
    context: Any,
    *,
    total_resources: int,
    batch_size: int,
    build_batch_sql: Any,
    numbered_table: str,
) -> tuple[_ApplyTotals, dict[str, Any]]:
    """Run the batch loop holding the store's refresh lock; fails if another refresh holds it."""
    cursor.execute(
        f"""
        DECLARE @lock_result INT;
        EXEC @lock_result = sys.sp_getapplock
            @Resource = N'{_REFRESH_LOCK_NAME}',
            @LockMode = N'Exclusive',
            @LockOwner = N'Session',
            @LockTimeout = 0;
        SELECT @lock_result AS lock_result;
        """
    )
    lock_row = _fetch_single_row_result(cursor, result_name="applock acquire")
    if int(lock_row[0]) < 0:
        raise RuntimeError("Could not acquire SFI_datapoint_store refresh lock")
    try:
        return _apply_with_backfill_handling(
            cursor,
            conn,
            context,
            total_resources=total_resources,
            batch_size=batch_size,
            build_batch_sql=build_batch_sql,
            numbered_table=numbered_table,
        )
    finally:
        cursor.execute(
            f"EXEC sys.sp_releaseapplock "
            f"@Resource = N'{_REFRESH_LOCK_NAME}', @LockOwner = N'Session';"
        )


class _RefreshOutcome(NamedTuple):
    result: dg.MaterializeResult
    next_checkpoint: datetime | None
    inserted_rows: int


def _execute_incremental_refresh(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    dfm: DfmManager,
    checkpoint: datetime,
) -> _RefreshOutcome:
    """Refresh the resources changed from the checkpoint; returns the result and next checkpoint."""
    start_ms = time.monotonic_ns() // 1_000_000
    read_from_str = _format_stamp(checkpoint)
    context.log.info("Incremental refresh of %s from checkpoint %s", _STORE_TABLE, read_from_str)

    pivot_sql = _build_sfi_props_pivot_sql()
    number_sql = _build_number_changed_resources_sql()
    preflight_mode = _qr_preflight_mode()
    batch_size = _incremental_batch_size(context)

    with mssql_target_dso.get_connection() as conn:
        cursor = conn.cursor()
        try:
            high_water = _source_high_water(cursor)
            next_checkpoint = _next_checkpoint(dfm, high_water) or checkpoint
            upper_bound_str = _format_stamp(high_water) if high_water else None
            context.log.info(
                "Reading changes from %s to source high-water mark %s.",
                read_from_str,
                upper_bound_str,
            )
            cursor.execute(_build_changed_resources_sql(read_from_str, upper_bound_str))

            cursor.execute("SELECT COUNT(*) FROM #changed_resources")
            changed_count = int(cursor.fetchone()[0])

            if changed_count == 0:
                cursor.execute(f"SELECT COUNT(*) FROM {_STORE_TABLE}")
                row_count = int(cursor.fetchone()[0])
                conn.commit()

                context.log.info(
                    "No changed resources since the checkpoint — skipping refresh. "
                    "Store has %d rows.",
                    row_count,
                )
                result: dg.MaterializeResult = dg.MaterializeResult(
                    metadata={
                        "target_table": dg.MetadataValue.text("fhir.SFI_datapoint_store"),
                        "row_count": dg.MetadataValue.int(row_count),
                        "source_view": dg.MetadataValue.text("fhir.SFI_datapoint_build"),
                        "refresh_mode": dg.MetadataValue.text("incremental_noop"),
                        "changed_resources": dg.MetadataValue.int(0),
                        "deleted_rows": dg.MetadataValue.int(0),
                        "inserted_rows": dg.MetadataValue.int(0),
                    }
                )
                return _RefreshOutcome(result, next_checkpoint, 0)

            context.log.info("Found %d changed resources to process.", changed_count)

            pivot_start = time.monotonic_ns() // 1_000_000
            cursor.execute(pivot_sql)
            pivot_ms = (time.monotonic_ns() // 1_000_000) - pivot_start
            context.log.info("Pre-pivoted sfi_properties into #sfi_props_pivot (%dms).", pivot_ms)

            preflight_stats: dict[str, int] = {}
            preflight_errors: list[str] = []

            if preflight_mode == _QR_PREFLIGHT_MODE_SKIP:
                context.log.info(
                    "QR -> SFI preflight skipped (%s=%s). The build INNER JOIN on "
                    "Questionnaire_item still drops un-joinable QR rows, so no invalid "
                    "rows are written — but this does NOT detect silent under-emission "
                    "from an incomplete Questionnaire_item. Set %s=warn for join "
                    "diagnostics.",
                    _QR_PREFLIGHT_MODE_ENV,
                    _QR_PREFLIGHT_MODE_SKIP,
                    _QR_PREFLIGHT_MODE_ENV,
                )
            else:
                preflight_sql = _build_qr_sfi_preflight_sql()
                cursor.execute(preflight_sql)
                preflight_row = _fetch_single_row_result(
                    cursor, result_name="QR -> SFI preflight stats"
                )
                preflight_stats = _row_to_qr_preflight_stats(preflight_row)
                preflight_errors = _validate_qr_preflight_stats(preflight_stats)

                context.log.info(
                    "QR -> SFI preflight: %d changed QR resources, %d QRI rows, "
                    "%d SFI-joinable QRI rows across %d QR resources, "
                    "fallback_key_usage=%d.",
                    preflight_stats["qr_changed_resources"],
                    preflight_stats["qri_total"],
                    preflight_stats["qri_sfi_joinable"],
                    preflight_stats["qri_sfi_joinable_distinct_resources"],
                    preflight_stats["qr_fallback_key_usage"],
                )

                if preflight_errors:
                    message = "QR -> SFI preflight found issues: " + "; ".join(preflight_errors)
                    if preflight_mode == _QR_PREFLIGHT_MODE_FAIL:
                        conn.rollback()
                        raise RuntimeError(message)
                    context.log.warning(
                        "%s. Continuing because %s=%s.",
                        message,
                        _QR_PREFLIGHT_MODE_ENV,
                        _QR_PREFLIGHT_MODE_WARN,
                    )

            cursor.execute(number_sql)
            number_row = _fetch_single_row_result(cursor, result_name="number changed resources")
            total_resources = int(number_row[0])
            total_batches = (total_resources + batch_size - 1) // batch_size

            context.log.info(
                "Batched apply: %d resources in %d batches of %d.",
                total_resources,
                total_batches,
                batch_size,
            )

            totals, backfill_metadata = _apply_under_refresh_lock(
                cursor,
                conn,
                context,
                total_resources=total_resources,
                batch_size=batch_size,
                build_batch_sql=_build_inline_batch_apply_sql,
                numbered_table="#changed_numbered",
            )
            deleted_total = totals.deleted
            inserted_total = totals.inserted
            batch_num = totals.batches

            cursor.execute(f"SELECT COUNT(*) FROM {_STORE_TABLE}")
            row_count = int(cursor.fetchone()[0])

            # Post-apply follow-up signal: changed QR resources that produced
            # zero datapoints (possible silent under-emission via the build
            # INNER JOIN on Questionnaire_item — undetectable in preflight
            # mode 'skip'). Reported as metadata; WARNING above threshold.
            cursor.execute(_build_qr_zero_datapoint_count_sql())
            qr_zero_datapoints = int(cursor.fetchone()[0])

            conn.commit()

            zero_threshold = _qr_zero_warn_threshold(context)
            if qr_zero_datapoints > zero_threshold:
                context.log.warning(
                    "%d changed QuestionnaireResponse resources yielded ZERO "
                    "datapoints (threshold=%d). Possible silent under-emission "
                    "from an incomplete fhir.Questionnaire_item — set %s=warn "
                    "for join diagnostics. Note: QRs without SFI elements "
                    "legitimately yield zero; tune %s if a steady baseline exists.",
                    qr_zero_datapoints,
                    zero_threshold,
                    _QR_PREFLIGHT_MODE_ENV,
                    _QR_ZERO_WARN_THRESHOLD_ENV,
                )

            duration_ms = (time.monotonic_ns() // 1_000_000) - start_ms
            context.log.info(
                "Refreshed %s: %d changed resources, %d batches, %d deleted, "
                "%d inserted, %d total rows (mode=%s, %dms)",
                _STORE_TABLE,
                changed_count,
                batch_num,
                deleted_total,
                inserted_total,
                row_count,
                "incremental",
                duration_ms,
            )

            result = dg.MaterializeResult(
                metadata={
                    "target_table": dg.MetadataValue.text("fhir.SFI_datapoint_store"),
                    "row_count": dg.MetadataValue.int(row_count),
                    "source_view": dg.MetadataValue.text("fhir.SFI_datapoint_build"),
                    "refresh_mode": dg.MetadataValue.text("incremental"),
                    "qr_preflight_mode": dg.MetadataValue.text(preflight_mode),
                    "qr_preflight_status": dg.MetadataValue.text(
                        "skipped"
                        if preflight_mode == _QR_PREFLIGHT_MODE_SKIP
                        else ("failed_warn_only" if preflight_errors else "success")
                    ),
                    "qr_preflight_errors": dg.MetadataValue.text("; ".join(preflight_errors)),
                    "changed_resources": dg.MetadataValue.int(changed_count),
                    "deleted_rows": dg.MetadataValue.int(deleted_total),
                    "inserted_rows": dg.MetadataValue.int(inserted_total),
                    "qr_resources_zero_datapoints": dg.MetadataValue.int(qr_zero_datapoints),
                    "incremental_batches": dg.MetadataValue.int(batch_num),
                    "incremental_batch_size": dg.MetadataValue.int(batch_size),
                    **_backfill_metadata_values(backfill_metadata),
                    "duration_ms": dg.MetadataValue.int(int(duration_ms)),
                    **{key: dg.MetadataValue.int(value) for key, value in preflight_stats.items()},
                }
            )
            return _RefreshOutcome(result, next_checkpoint, inserted_total)
        except Exception as exc:
            if _is_store_missing_error(exc):
                conn.rollback()
                context.log.warning(
                    "Encountered missing %s during refresh; "
                    "rebuilding from DSO FHIR DDL and retrying with batched reconciliation.",
                    _STORE_TABLE,
                )
                _ensure_store_table_exists(context, mssql_target_dso)
                return _execute_full_reconciliation(context, mssql_target_dso, dfm)
            raise
        finally:
            cursor.close()


def _reconciliation_gap_guard(cursor: Any, conn: Any, context: Any) -> list[str]:
    """Check the QR -> SFI join gap before a rebuild; raises in 'fail' mode, else returns the issues."""
    preflight_mode = _qr_preflight_mode()
    # QR -> SFI join-gap guard BEFORE any DELETE. Reconciliation rebuilds
    # from all current Questionnaire_item, so a gap here means QR items
    # whose SFI Questionnaire_item is genuinely missing/version-skewed —
    # the build INNER JOIN would silently drop them and the per-batch
    # DELETE would make that permanent. In 'fail' (default) this aborts
    # the whole rebuild before touching the store.
    recon_preflight_errors: list[str] = []
    if preflight_mode == _QR_PREFLIGHT_MODE_SKIP:
        context.log.info(
            "Reconciliation QR -> SFI gap check skipped (%s=%s).",
            _QR_PREFLIGHT_MODE_ENV,
            _QR_PREFLIGHT_MODE_SKIP,
        )
    else:
        cursor.execute(_build_reconciliation_qr_gap_sql())
        gap_row = _fetch_single_row_result(cursor, result_name="reconciliation QR -> SFI gap")
        recon_preflight_stats = {
            "qri_total": int(gap_row[0] or 0),
            "qri_sfi_joinable": int(gap_row[1] or 0),
            "qri_without_link_id": int(gap_row[2] or 0),
        }
        recon_preflight_errors = _validate_qr_preflight_stats(recon_preflight_stats)
        context.log.info(
            "Reconciliation QR -> SFI gap: %d QRI rows, %d SFI-joinable.",
            recon_preflight_stats["qri_total"],
            recon_preflight_stats["qri_sfi_joinable"],
        )
        if recon_preflight_errors:
            message = "Reconciliation QR -> SFI gap check found issues: " + "; ".join(
                recon_preflight_errors
            )
            if preflight_mode == _QR_PREFLIGHT_MODE_FAIL:
                conn.rollback()
                raise RuntimeError(message)
            context.log.warning(
                "%s. Continuing because %s=%s.",
                message,
                _QR_PREFLIGHT_MODE_ENV,
                _QR_PREFLIGHT_MODE_WARN,
            )
    return recon_preflight_errors


def _execute_full_reconciliation(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    dfm: DfmManager,
) -> _RefreshOutcome:
    """Rebuild the whole store in batches; returns the result and next checkpoint."""
    start_ms = time.monotonic_ns() // 1_000_000
    batch_size = _reconciliation_batch_size(context)

    preflight_mode = _qr_preflight_mode()

    with mssql_target_dso.get_connection() as conn:
        cursor = conn.cursor()
        try:
            recon_preflight_errors = _reconciliation_gap_guard(cursor, conn, context)

            high_water = _source_high_water(cursor)
            next_checkpoint = _next_checkpoint(dfm, high_water)
            setup_sql = _build_reconciliation_setup_sql()
            cursor.execute(setup_sql)
            setup_row = _fetch_single_row_result(cursor, result_name="reconciliation setup total")
            total_resources = int(setup_row[0])

            total_batches = (total_resources + batch_size - 1) // batch_size
            context.log.info(
                "Reconciliation setup complete: %d resources, %d batches of %d.",
                total_resources,
                total_batches,
                batch_size,
            )

            totals, backfill_metadata = _apply_under_refresh_lock(
                cursor,
                conn,
                context,
                total_resources=total_resources,
                batch_size=batch_size,
                build_batch_sql=_build_reconciliation_batch_sql,
                numbered_table="#reconcile_resources",
            )
            deleted_total = totals.deleted
            inserted_total = totals.inserted
            batch_num = totals.batches

            cursor.execute(f"SELECT COUNT(*) FROM {_STORE_TABLE}")
            row = cursor.fetchone()
            row_count = int(row[0]) if row else 0
            conn.commit()

            duration_ms = (time.monotonic_ns() // 1_000_000) - start_ms

            context.log.info(
                "Batched reconciliation of %s completed: %d resources, %d batches, "
                "%d deleted, %d inserted, %d total rows (%dms)",
                _STORE_TABLE,
                total_resources,
                batch_num,
                deleted_total,
                inserted_total,
                row_count,
                duration_ms,
            )
            result: dg.MaterializeResult = dg.MaterializeResult(
                metadata={
                    "target_table": dg.MetadataValue.text("fhir.SFI_datapoint_store"),
                    "row_count": dg.MetadataValue.int(row_count),
                    "source_view": dg.MetadataValue.text("fhir.SFI_datapoint_build"),
                    "refresh_mode": dg.MetadataValue.text("batched_reconciliation"),
                    "qr_preflight_mode": dg.MetadataValue.text(preflight_mode),
                    "qr_preflight_status": dg.MetadataValue.text(
                        "skipped"
                        if preflight_mode == _QR_PREFLIGHT_MODE_SKIP
                        else ("warned" if recon_preflight_errors else "success")
                    ),
                    "qr_preflight_errors": dg.MetadataValue.text("; ".join(recon_preflight_errors)),
                    "reconciled_resources": dg.MetadataValue.int(total_resources),
                    "reconciliation_batches": dg.MetadataValue.int(batch_num),
                    "deleted_rows": dg.MetadataValue.int(deleted_total),
                    "inserted_rows": dg.MetadataValue.int(inserted_total),
                    "batch_size": dg.MetadataValue.int(batch_size),
                    **_backfill_metadata_values(backfill_metadata),
                    "duration_ms": dg.MetadataValue.int(int(duration_ms)),
                }
            )
            return _RefreshOutcome(result, next_checkpoint, inserted_total)
        finally:
            cursor.close()


class RebuildSlice(NamedTuple):
    first_partition: int
    last_partition: int
    resources: int


def plan_rebuild_slices(
    partition_counts: list[tuple[int, int]], *, min_resources: int, done_through: int | None
) -> list[RebuildSlice]:
    """Group the partitions after ``done_through`` into consecutive slices of at least
    ``min_resources`` resources; the last slice holds what is left."""
    slices: list[RebuildSlice] = []
    first: int | None = None
    last = 0
    resources = 0
    for partition, count in sorted(partition_counts):
        if done_through is not None and partition <= done_through:
            continue
        if first is None:
            first = partition
        last = partition
        resources += count
        if resources >= min_resources:
            slices.append(RebuildSlice(first, last, resources))
            first, resources = None, 0
    if first is not None:
        slices.append(RebuildSlice(first, last, resources))
    return slices


def _build_rebuild_resources_sql() -> str:
    """Build SQL that fills the rebuild's resource list with the source resources and the store
    partition of their source date."""
    return f"""
        SET NOCOUNT ON;

        TRUNCATE TABLE {_REBUILD_RESOURCES_TABLE};

        WITH source_resources AS (
            SELECT
                CAST(N'Observation' AS NVARCHAR(50)) AS source_resource,
                so.[observation_id] AS source_resource_id
            FROM [fhir].[Observation] AS so
            WHERE so.[element_system] = N'urn:dk:ifdb:sfi'

            UNION

            SELECT
                CAST(N'QuestionnaireResponse' AS NVARCHAR(50)) AS source_resource,
                sq.[qr_id] AS source_resource_id
            FROM [fhir].[QuestionnaireResponse] AS sq

            UNION

            SELECT
                CAST(N'QuestionnaireResponse' AS NVARCHAR(50)) AS source_resource,
                si.[qr_id] AS source_resource_id
            FROM [fhir].[QuestionnaireResponse_item] AS si
        )
        INSERT INTO {_REBUILD_RESOURCES_TABLE} WITH (TABLOCK)
            ([partition_number], [source_resource], [source_resource_id])
        SELECT
            {_part.partition_number_expr("d.dt")},
            c.[source_resource],
            c.[source_resource_id]
        FROM source_resources AS c
        {_part.source_date_join_sql("c")}
        WHERE c.[source_resource_id] IS NOT NULL;
    """


_REBUILD_RESOURCES_LISTED_SQL = f"""
    SELECT CASE WHEN EXISTS (SELECT 1 FROM {_REBUILD_RESOURCES_TABLE}) THEN 1 ELSE 0 END;
"""


def _build_rebuild_partition_counts_sql(after_partition: int | None) -> str:
    """Build SQL that counts the listed resources per partition after ``after_partition``."""
    remaining = (
        "" if after_partition is None else f"WHERE [partition_number] > {int(after_partition)}"
    )
    return f"""
        SELECT [partition_number], COUNT_BIG(*)
        FROM {_REBUILD_RESOURCES_TABLE}
        {remaining}
        GROUP BY [partition_number]
        ORDER BY [partition_number];
    """


def _build_rebuild_slice_sql(first_partition: int, last_partition: int) -> str:
    """Build SQL that puts one slice's resources in #changed_resources."""
    return f"""
        SET NOCOUNT ON;

        IF OBJECT_ID(N'tempdb..#changed_resources') IS NOT NULL
            DROP TABLE #changed_resources;

        SELECT
            r.[source_resource],
            r.[source_resource_id],
            CAST(NULL AS DATETIME2(0)) AS changed_at
        INTO #changed_resources
        FROM {_REBUILD_RESOURCES_TABLE} AS r
        WHERE r.[partition_number] BETWEEN {int(first_partition)} AND {int(last_partition)};
    """


def slices_within_budget(resources_done: int, max_resources: int | None) -> bool:
    """May another slice start? The first always may; later ones while the run is under budget."""
    return max_resources is None or resources_done == 0 or resources_done < max_resources


def _execute_sliced_rebuild(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    dfm: DfmManager,
    *,
    max_resources: int | None = None,
) -> _RefreshOutcome:
    """Rebuild an emptied store one slice of partitions at a time.

    Each slice is in the store and recorded before the next one starts, so a rerun continues
    after the last recorded slice and ends on the checkpoint the first run read. With a resource
    budget the run stops between slices and returns no checkpoint until the last slice is in.
    The first run lists the resources once; later runs read their slices from that list.
    """
    start_ms = time.monotonic_ns() // 1_000_000
    batch_size = _reconciliation_batch_size(context)

    with mssql_target_dso.get_connection() as conn:
        cursor = conn.cursor()
        try:
            done = dfm.get_checkpoint(STORE_DFM_SCHEMA, STORE_DFM_TABLE, scope=REBUILD_DONE_SCOPE)
            done_through = int(done) if done else None
            # The gap check reads every QR item; it guards the rebuild once, before the first slice.
            preflight_errors = (
                _reconciliation_gap_guard(cursor, conn, context) if done_through is None else []
            )

            next_checkpoint = _parse_checkpoint(
                dfm.get_checkpoint(STORE_DFM_SCHEMA, STORE_DFM_TABLE, scope=REBUILD_START_SCOPE)
            )
            if next_checkpoint is None:
                next_checkpoint = _next_checkpoint(dfm, _source_high_water(cursor))
                if next_checkpoint is not None:
                    dfm.set_checkpoint(
                        STORE_DFM_SCHEMA,
                        STORE_DFM_TABLE,
                        value=_format_stamp(next_checkpoint),
                        mode="full_load",
                        scope=REBUILD_START_SCOPE,
                    )

            listed = False
            if done_through is not None:
                cursor.execute(_REBUILD_RESOURCES_LISTED_SQL)
                listed = bool(cursor.fetchone()[0])
            if not listed:
                cursor.execute(_build_rebuild_resources_sql())
                conn.commit()
            cursor.execute(_build_rebuild_partition_counts_sql(done_through))
            partition_counts = [(int(p), int(n)) for p, n in cursor.fetchall()]
            conn.commit()
            slices = plan_rebuild_slices(
                partition_counts,
                min_resources=_REBUILD_SLICE_MIN_RESOURCES,
                done_through=done_through,
            )
            context.log.info(
                "Rebuild in slices of %s: %d resources in %d partitions; %d slices left%s.",
                _STORE_TABLE,
                sum(count for _, count in partition_counts),
                len(partition_counts),
                len(slices),
                f", continuing after partition {done_through}" if done_through else "",
            )

            cursor.execute(_build_sfi_props_pivot_sql())
            deleted_total = inserted_total = batch_num = finished = resources_done = 0
            for number, piece in enumerate(slices, start=1):
                if not slices_within_budget(resources_done, max_resources):
                    context.log.info(
                        "Budget of %d resources reached after %d: %d of %d slices left "
                        "for the next run.",
                        max_resources or 0,
                        resources_done,
                        len(slices) - finished,
                        len(slices),
                    )
                    break
                cursor.execute(
                    _build_rebuild_slice_sql(piece.first_partition, piece.last_partition)
                )
                cursor.execute(_build_number_changed_resources_sql())
                number_row = _fetch_single_row_result(cursor, result_name="number slice resources")
                context.log.info(
                    "Slice %d/%d: partitions %d-%d, %d resources.",
                    number,
                    len(slices),
                    piece.first_partition,
                    piece.last_partition,
                    piece.resources,
                )
                totals, _ = _apply_under_refresh_lock(
                    cursor,
                    conn,
                    context,
                    total_resources=int(number_row[0]),
                    batch_size=batch_size,
                    build_batch_sql=_build_inline_batch_apply_sql,
                    numbered_table="#changed_numbered",
                )
                conn.commit()
                dfm.set_checkpoint(
                    STORE_DFM_SCHEMA,
                    STORE_DFM_TABLE,
                    value=str(piece.last_partition),
                    mode="full_load",
                    scope=REBUILD_DONE_SCOPE,
                )
                deleted_total += totals.deleted
                inserted_total += totals.inserted
                batch_num += totals.batches
                finished += 1
                resources_done += piece.resources

            slices_left = len(slices) - finished
            if slices_left == 0:
                cursor.execute(f"TRUNCATE TABLE {_REBUILD_RESOURCES_TABLE}")
            cursor.execute(f"SELECT COUNT_BIG(*) FROM {_STORE_TABLE}")
            row_count = int(cursor.fetchone()[0])
            conn.commit()
            duration_ms = (time.monotonic_ns() // 1_000_000) - start_ms
            context.log.info(
                "Rebuild in slices of %s %s: %d slices, %d batches, %d deleted, "
                "%d inserted, %d total rows (%dms)",
                _STORE_TABLE,
                "completed" if slices_left == 0 else f"paused with {slices_left} slices left",
                finished,
                batch_num,
                deleted_total,
                inserted_total,
                row_count,
                duration_ms,
            )
            result: dg.MaterializeResult = dg.MaterializeResult(
                metadata={
                    "target_table": dg.MetadataValue.text("fhir.SFI_datapoint_store"),
                    "row_count": dg.MetadataValue.int(row_count),
                    "source_view": dg.MetadataValue.text("fhir.SFI_datapoint_build"),
                    "refresh_mode": dg.MetadataValue.text("rebuild_in_slices"),
                    "qr_preflight_errors": dg.MetadataValue.text("; ".join(preflight_errors)),
                    "slices": dg.MetadataValue.int(finished),
                    "slices_left": dg.MetadataValue.int(slices_left),
                    "continued_after_partition": dg.MetadataValue.int(done_through or 0),
                    "resource_list_reused": dg.MetadataValue.bool(listed),
                    "reconciliation_batches": dg.MetadataValue.int(batch_num),
                    "deleted_rows": dg.MetadataValue.int(deleted_total),
                    "inserted_rows": dg.MetadataValue.int(inserted_total),
                    "batch_size": dg.MetadataValue.int(batch_size),
                    "duration_ms": dg.MetadataValue.int(int(duration_ms)),
                }
            )
            return _RefreshOutcome(
                result, next_checkpoint if slices_left == 0 else None, inserted_total
            )
        finally:
            cursor.close()


def _backfill_metadata_values(values: dict[str, Any]) -> dict[str, Any]:
    """Backfill-metadata som Dagster-metadataværdier (bool/int/float/tekst)."""
    out: dict[str, Any] = {}
    for key, value in values.items():
        if isinstance(value, bool):
            out[key] = dg.MetadataValue.bool(value)
        elif isinstance(value, int):
            out[key] = dg.MetadataValue.int(value)
        elif isinstance(value, float):
            out[key] = dg.MetadataValue.float(value)
        else:
            out[key] = dg.MetadataValue.text(str(value))
    return out


def _refresh_sfi_datapoint_store(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
    config: RunModeConfig,
    *,
    in_slices: bool = False,
    max_resources: int | None = None,
) -> dg.MaterializeResult:
    """Refresh the store under its DFM run; full_load or a missing checkpoint rebuilds it."""
    if config.mode not in ("delta", "full_load"):
        raise ValueError(f"mode {config.mode!r} is not supported; use 'delta' or 'full_load'")
    dfm = DfmManager(mssql_source_staging, context)
    # Uden aftagere, og mens storen genopbygges i portioner, står den daglige opfriskning stille.
    if config.mode == "delta" and (
        sfi_consumers_absent(context, dfm) or sfi_store_rebuild_pending(dfm)
    ):
        context.log.warning(
            "%s: the refresh is paused while the SFI chain runs without consumers or the "
            "store is rebuilt in portions; the store and its checkpoint are untouched.",
            _STORE_TABLE,
        )
        return dg.MaterializeResult(metadata={"paused": dg.MetadataValue.bool(True)})
    _ensure_store_table_exists(context, mssql_target_dso)

    run_ctx = dfm.start_dfm_run(
        STORE_DFM_SCHEMA,
        STORE_DFM_TABLE,
        dagster_run_id=context.run_id,
        mode=config.mode,
        scope=STORE_DFM_SCOPE,
    )
    try:
        checkpoint = _parse_checkpoint(run_ctx.checkpoint)
        if in_slices:
            outcome = _execute_sliced_rebuild(
                context, mssql_target_dso, dfm, max_resources=max_resources
            )
        elif config.mode == "full_load" or checkpoint is None:
            context.log.info(
                "%s: batched reconciliation (%s).",
                _STORE_TABLE,
                "full_load" if config.mode == "full_load" else "no checkpoint",
            )
            outcome = _execute_full_reconciliation(context, mssql_target_dso, dfm)
        else:
            outcome = _execute_incremental_refresh(context, mssql_target_dso, dfm, checkpoint)
        next_value = _format_stamp(outcome.next_checkpoint) if outcome.next_checkpoint else None
        if next_value and config.should_advance_checkpoint:
            dfm.set_checkpoint(
                STORE_DFM_SCHEMA,
                STORE_DFM_TABLE,
                value=next_value,
                mode=config.mode,
                scope=STORE_DFM_SCOPE,
            )
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=next_value, rows_affected=outcome.inserted_rows
        )
        return outcome.result
    except BaseException as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise


_REFRESH_TAGS = {"domain": "fhir", "layer": "dso_sync", "type": "sfi_datapoint_refresh"}


@dg.asset(
    name="dso_refresh_sfi_datapoint_daily",
    group_name="fhir_dso_sync_dfm",
    compute_kind="mssql",
    deps=_SFI_UPSTREAM_DEPS,
    tags=_REFRESH_TAGS,
    description=(
        "Incremental refresh of fhir.SFI_datapoint_store on DSO from its DFM checkpoint "
        "(scope sfi_store): processes only resources DSO wrote since then. full_load, or a "
        "missing checkpoint, rebuilds the store. Runs in ifdb_dfm_daily_job after the "
        "Observation/QR DSO sync."
    ),
)
def dso_refresh_sfi_datapoint_daily(
    context: dg.AssetExecutionContext,
    config: RunModeConfig,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return _refresh_sfi_datapoint_store(context, mssql_target_dso, mssql_source_staging, config)


@dg.asset(
    name="dso_reconcile_sfi_datapoint_store",
    group_name="fhir_dso_sync_maintenance",
    compute_kind="mssql",
    deps=_SFI_UPSTREAM_DEPS,
    tags={**_REFRESH_TAGS, "type": "sfi_datapoint_reconciliation"},
    description=(
        "Batched rebuild of fhir.SFI_datapoint_store on DSO: the daily refresh in full_load, "
        "on the same DFM checkpoint. Use after full-load/backfill upstream runs."
    ),
)
def dso_reconcile_sfi_datapoint_store(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
) -> dg.MaterializeResult:
    return reconcile_sfi_datapoint_store(context, mssql_target_dso, mssql_source_staging)


def reconcile_sfi_datapoint_store(
    context: dg.AssetExecutionContext,
    mssql_target_dso: MSSQLResource,
    mssql_source_staging: MSSQLResource,
    *,
    in_slices: bool = False,
    max_resources: int | None = None,
) -> dg.MaterializeResult:
    """Rebuild the whole store in batches and set its checkpoint when done.

    ``in_slices`` is for a store that was emptied first: it rebuilds partition slice by slice
    and continues an interrupted rebuild instead of starting over. ``max_resources`` stops
    it between slices once that many resources are in; metadata ``slices_left`` says whether
    the rebuild is done.
    """
    return _refresh_sfi_datapoint_store(
        context,
        mssql_target_dso,
        mssql_source_staging,
        RunModeConfig(mode="full_load"),
        in_slices=in_slices,
        max_resources=max_resources,
    )


all_sfi_datapoint_refresh_assets = [
    dso_refresh_sfi_datapoint_daily,
    dso_reconcile_sfi_datapoint_store,
]
