# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: Personale (Dimension Layer, full rebuild)

Groups the rows of fhir.Practitioner into staff persons. fhir.Practitioner holds
one row per EPJ account (EPJI) and one per person on the payroll (SilkeborgData);
a person often holds several EPJ accounts.

The person key (clean_code_Personale) is built from one of two values:

* ``REGIONSID_<RegionsId>``: the account's RegionsId, upper-cased and trimmed.
  A live account without one joins a group when it is the only live account
  without a RegionsId that holds its CPR, and every live account that holds the
  CPR and has a RegionsId has that same one. A deleted account without one keeps
  the person it had in bridge.PersonaleKonto.
* ``PRACTITIONER_<practitioner_id>``: an account that no group claims.

A live SilkeborgData person joins the group whose accounts hold its CPR. Under
several groups, a group with an active account wins, then the smallest RegionsId.
Without a group it joins one of the ungrouped accounts that hold its CPR: a person
with an active account first, then the smallest person key. Otherwise it becomes a
person of its own. A superseded SilkeborgData
row follows the live row that names its CPR as the previous one, else keeps the
person it had in bridge.PersonaleKonto, else becomes a person of its own.

The person's name comes from one winning row: live before deleted, EPJ before
SilkeborgData, active first, then the latest last_updated, then the smallest
practitioner_id.

CPR is read from arc.epji_practitioner_identifier and fhir.Practitioner into
#tables only. It is never written to stg.*, and no log line, exception or
metadata value carries one: every check reports counts only.

Writes stg.bridge_PersonaleKonto (one row per fhir.Practitioner row) and
stg.dim_Personale (one row per person the bridge references; dw_is_deleted = 1
when none of the person's rows is live).
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, RetryPolicy, asset
from DSA.FHIR.Practitioner.practitioner_common import (
    SOURCE_TABLE_CODE as SILKEBORGDATA_SOURCE_TABLE,
)
from DSA.FHIR.Practitioner.Practitioner_EPJI_dfm import ARCHIVE_TABLE as EPJI_ARCHIVE_TABLE
from DSA.FHIR.Practitioner.Practitioner_EPJI_dfm import (
    IDENTIFIER_ARCHIVE_TABLE as EPJI_IDENTIFIER_ARCHIVE_TABLE,
)
from DSA.FHIR.Practitioner.Practitioner_EPJI_dfm import SOURCE_TABLE_CODE as EPJI_SOURCE_TABLE
from utils.fhir.identifier_systems import SYSTEM_EPJI_CPR
from utils.sql.collation import EXACT_MATCH_COLLATION, PATTERN_COLLATION
from utils.sql_safety import safe_table_ref

REGIONSID_PREFIX = "REGIONSID_"
PRACTITIONER_PREFIX = "PRACTITIONER_"

# The rule that placed a row; each name is also the row's metadata key.
RULE_ACCOUNT_REGIONSID = "accounts_regionsid"
RULE_ACCOUNT_FALLBACK_CPR = "accounts_fallback_cpr"
RULE_ACCOUNT_SHARED_CPR = "accounts_shared_cpr"
RULE_ACCOUNT_DELETED_KEPT = "accounts_deleted_kept"
RULE_ACCOUNT_OWN_PERSON = "accounts_own_person"
RULE_SILKEBORGDATA_ONE_GROUP = "silkeborgdata_one_group"
RULE_SILKEBORGDATA_GROUPS_ONE_ACTIVE = "silkeborgdata_multiple_groups_one_active"
RULE_SILKEBORGDATA_GROUPS_SEVERAL_ACTIVE = "silkeborgdata_multiple_groups_several_active"
RULE_SILKEBORGDATA_GROUPS_NONE_ACTIVE = "silkeborgdata_multiple_groups_no_active"
RULE_SILKEBORGDATA_ACCOUNT_PERSON = "silkeborgdata_account_person"
RULE_SILKEBORGDATA_SUPERSEDED_FOLLOWED = "silkeborgdata_superseded_followed"
RULE_SILKEBORGDATA_SUPERSEDED_KEPT = "silkeborgdata_superseded_kept"
RULE_SILKEBORGDATA_OWN_PERSON = "silkeborgdata_own_person"

RULES: tuple[str, ...] = (
    RULE_ACCOUNT_REGIONSID,
    RULE_ACCOUNT_FALLBACK_CPR,
    RULE_ACCOUNT_SHARED_CPR,
    RULE_ACCOUNT_DELETED_KEPT,
    RULE_ACCOUNT_OWN_PERSON,
    RULE_SILKEBORGDATA_ONE_GROUP,
    RULE_SILKEBORGDATA_GROUPS_ONE_ACTIVE,
    RULE_SILKEBORGDATA_GROUPS_SEVERAL_ACTIVE,
    RULE_SILKEBORGDATA_GROUPS_NONE_ACTIVE,
    RULE_SILKEBORGDATA_ACCOUNT_PERSON,
    RULE_SILKEBORGDATA_SUPERSEDED_FOLLOWED,
    RULE_SILKEBORGDATA_SUPERSEDED_KEPT,
    RULE_SILKEBORGDATA_OWN_PERSON,
)

_CPR_DIGITS = "[0-9]" * 10
_CPR_PREFIXED = "[A-Za-z]" * 7 + _CPR_DIGITS


def sql_cpr(column: str) -> str:
    """The 10-digit CPR from a trimmed raw value: 10 digits, or 7 letters + 10 digits; else NULL.

    LIKE and RIGHT only, so no conversion error can carry the value into a message.
    """
    return (
        f"CASE WHEN {column} COLLATE {PATTERN_COLLATION} LIKE '{_CPR_DIGITS}' THEN {column} "
        f"WHEN {column} COLLATE {PATTERN_COLLATION} LIKE '{_CPR_PREFIXED}' "
        f"THEN RIGHT({column}, 10) "
        f"ELSE NULL END"
    )


def _is_group_key(column: str) -> str:
    return f"{column} LIKE N'{REGIONSID_PREFIX.replace('_', '[_]')}%'"


SOURCE_CHECK_SQL = f"""
    SELECT
        SUM(CASE WHEN source_table = N'{EPJI_SOURCE_TABLE}' AND dw_is_deleted = 0
                 THEN 1 ELSE 0 END),
        SUM(CASE WHEN source_table IS NULL
                   OR source_table NOT IN (N'{EPJI_SOURCE_TABLE}', N'{SILKEBORGDATA_SOURCE_TABLE}')
                 THEN 1 ELSE 0 END)
    FROM [fhir].[Practitioner];
"""

# CPR columns stay as wide as the archive value, so no truncation error can show one.
ARCHIVE_ACCOUNTS_SQL = f"""
    DROP TABLE IF EXISTS #arc_konto;

    SELECT
        LTRIM(RTRIM(p.[EXTERNAL_ID])) COLLATE {EXACT_MATCH_COLLATION} AS kode,
        v.cpr_raw,
        {sql_cpr("v.cpr_raw")} AS cpr
    INTO #arc_konto
    FROM {safe_table_ref(EPJI_ARCHIVE_TABLE)} p
    LEFT JOIN {safe_table_ref(EPJI_IDENTIFIER_ARCHIVE_TABLE)} i
        ON i.[PRACTITIONER_PK] = p.[PK]
       AND i.[SYSTEM] = N'{SYSTEM_EPJI_CPR}'
       AND i.[dw_is_deleted] = 0
    CROSS APPLY (SELECT NULLIF(LTRIM(RTRIM(i.[VALUE])), '') AS cpr_raw) v
    WHERE p.[dw_is_deleted] = 0
      AND NULLIF(LTRIM(RTRIM(p.[EXTERNAL_ID])), '') IS NOT NULL;
"""

# The EPJI transform posts one owner per staff code, so a code held by two live
# archive rows means the archive and fhir.Practitioner disagree.
DUPLICATE_CODES_SQL = """
    SELECT COUNT(*) FROM (
        SELECT kode FROM #arc_konto GROUP BY kode HAVING COUNT(*) > 1
    ) d;
"""

ROWS_SQL = f"""
    DROP TABLE IF EXISTS #konto;

    SELECT
        p.practitioner_id,
        UPPER(NULLIF(LTRIM(RTRIM(p.identifier_regionsid)), '')) AS regionsid,
        a.cpr,
        CAST(CASE WHEN a.cpr_raw IS NOT NULL AND a.cpr IS NULL THEN 1 ELSE 0 END AS BIT)
            AS cpr_unknown_format,
        CAST(CASE WHEN p.dw_is_deleted = 0 THEN 1 ELSE 0 END AS BIT) AS is_live,
        p.active,
        p.name_text,
        p.name_family,
        p.name_given,
        p.last_updated
    INTO #konto
    FROM [fhir].[Practitioner] p
    LEFT JOIN #arc_konto a
        ON p.dw_is_deleted = 0
       AND a.kode = p.identifier_staff_exact
    WHERE p.source_table = N'{EPJI_SOURCE_TABLE}';

    DROP TABLE IF EXISTS #silkeborgdata;

    SELECT
        p.practitioner_id,
        v.cpr_raw,
        {sql_cpr("v.cpr_raw")} AS cpr,
        {sql_cpr("v.cpr_previous_raw")} AS cpr_previous,
        CAST(CASE WHEN p.dw_is_deleted = 0 THEN 1 ELSE 0 END AS BIT) AS is_live,
        p.active,
        p.name_text,
        p.name_family,
        p.name_given,
        p.last_updated
    INTO #silkeborgdata
    FROM [fhir].[Practitioner] p
    CROSS APPLY (
        SELECT NULLIF(LTRIM(RTRIM(p.identifier_cpr)), '') AS cpr_raw,
               NULLIF(LTRIM(RTRIM(p.identifier_cpr_previous)), '') AS cpr_previous_raw
    ) v
    WHERE p.source_table = N'{SILKEBORGDATA_SOURCE_TABLE}';
"""

ACCOUNT_PERSON_SQL = f"""
    DROP TABLE IF EXISTS #konto_person;

    WITH fallback AS (
        SELECT cpr, MIN(regionsid) AS regionsid
        FROM #konto
        WHERE is_live = 1 AND cpr IS NOT NULL AND regionsid IS NOT NULL
        GROUP BY cpr
        HAVING COUNT(DISTINCT regionsid) = 1
    ),
    uden_regionsid AS (
        SELECT cpr, COUNT(*) AS konti
        FROM #konto
        WHERE is_live = 1 AND cpr IS NOT NULL AND regionsid IS NULL
        GROUP BY cpr
    )
    SELECT
        k.practitioner_id,
        CAST(CASE
            WHEN k.regionsid IS NOT NULL THEN N'{REGIONSID_PREFIX}' + k.regionsid
            WHEN u.konti = 1 THEN N'{REGIONSID_PREFIX}' + f.regionsid
            WHEN prev.clean_code_Personale IS NOT NULL THEN prev.clean_code_Personale
            ELSE N'{PRACTITIONER_PREFIX}' + k.practitioner_id
        END AS NVARCHAR(300)) AS clean_code_Personale,
        CAST(CASE
            WHEN k.regionsid IS NOT NULL THEN '{RULE_ACCOUNT_REGIONSID}'
            WHEN u.konti = 1 THEN '{RULE_ACCOUNT_FALLBACK_CPR}'
            WHEN u.konti > 1 THEN '{RULE_ACCOUNT_SHARED_CPR}'
            WHEN prev.clean_code_Personale IS NOT NULL
             AND prev.clean_code_Personale <> N'{PRACTITIONER_PREFIX}' + k.practitioner_id
                THEN '{RULE_ACCOUNT_DELETED_KEPT}'
            ELSE '{RULE_ACCOUNT_OWN_PERSON}'
        END AS VARCHAR(60)) AS regel
    INTO #konto_person
    FROM #konto k
    LEFT JOIN fallback f
        ON k.regionsid IS NULL
       AND k.is_live = 1
       AND f.cpr = k.cpr
    LEFT JOIN uden_regionsid u ON u.cpr = f.cpr
    LEFT JOIN [bridge].[PersonaleKonto] prev
        ON k.regionsid IS NULL
       AND k.is_live = 0
       AND prev.bk_practitioner_id = k.practitioner_id;

    DROP TABLE IF EXISTS #epj_person;

    SELECT
        kp.clean_code_Personale,
        MAX(CASE WHEN k.is_live = 1 AND k.active = 1 THEN 1 ELSE 0 END) AS har_aktiv_konto
    INTO #epj_person
    FROM #konto k
    JOIN #konto_person kp ON kp.practitioner_id = k.practitioner_id
    GROUP BY kp.clean_code_Personale;

    DROP TABLE IF EXISTS #cpr_person;

    SELECT DISTINCT k.cpr, kp.clean_code_Personale
    INTO #cpr_person
    FROM #konto k
    JOIN #konto_person kp ON kp.practitioner_id = k.practitioner_id
    WHERE k.is_live = 1 AND k.cpr IS NOT NULL;
"""

SILKEBORGDATA_PERSON_SQL = f"""
    DROP TABLE IF EXISTS #silkeborgdata_person;

    WITH kandidat AS (
        SELECT
            s.practitioner_id,
            cp.clean_code_Personale,
            ep.har_aktiv_konto,
            CASE WHEN {_is_group_key("cp.clean_code_Personale")} THEN 1 ELSE 0 END AS er_gruppe
        FROM #silkeborgdata s
        JOIN #cpr_person cp ON cp.cpr = s.cpr
        JOIN #epj_person ep ON ep.clean_code_Personale = cp.clean_code_Personale
        WHERE s.is_live = 1
    ),
    optalt AS (
        SELECT
            practitioner_id,
            SUM(er_gruppe) AS grupper,
            SUM(er_gruppe * har_aktiv_konto) AS aktive_grupper
        FROM kandidat
        GROUP BY practitioner_id
    ),
    rangeret AS (
        SELECT
            practitioner_id,
            clean_code_Personale,
            ROW_NUMBER() OVER (
                PARTITION BY practitioner_id
                ORDER BY er_gruppe DESC, har_aktiv_konto DESC, clean_code_Personale ASC
            ) AS rn
        FROM kandidat
    )
    SELECT
        s.practitioner_id,
        CAST(COALESCE(r.clean_code_Personale, N'{PRACTITIONER_PREFIX}' + s.practitioner_id)
             AS NVARCHAR(300)) AS clean_code_Personale,
        CAST(CASE
            WHEN o.grupper = 1 THEN '{RULE_SILKEBORGDATA_ONE_GROUP}'
            WHEN o.grupper > 1 AND o.aktive_grupper = 1
                THEN '{RULE_SILKEBORGDATA_GROUPS_ONE_ACTIVE}'
            WHEN o.grupper > 1 AND o.aktive_grupper > 1
                THEN '{RULE_SILKEBORGDATA_GROUPS_SEVERAL_ACTIVE}'
            WHEN o.grupper > 1 THEN '{RULE_SILKEBORGDATA_GROUPS_NONE_ACTIVE}'
            WHEN o.practitioner_id IS NOT NULL THEN '{RULE_SILKEBORGDATA_ACCOUNT_PERSON}'
            ELSE '{RULE_SILKEBORGDATA_OWN_PERSON}'
        END AS VARCHAR(60)) AS regel
    INTO #silkeborgdata_person
    FROM #silkeborgdata s
    LEFT JOIN optalt o ON o.practitioner_id = s.practitioner_id
    LEFT JOIN rangeret r ON r.practitioner_id = s.practitioner_id AND r.rn = 1
    WHERE s.is_live = 1;

    INSERT INTO #silkeborgdata_person (practitioner_id, clean_code_Personale, regel)
    SELECT
        d.practitioner_id,
        COALESCE(f.clean_code_Personale, prev.clean_code_Personale,
                 N'{PRACTITIONER_PREFIX}' + d.practitioner_id),
        CASE
            WHEN f.clean_code_Personale IS NOT NULL THEN '{RULE_SILKEBORGDATA_SUPERSEDED_FOLLOWED}'
            WHEN prev.clean_code_Personale IS NOT NULL
             AND prev.clean_code_Personale <> N'{PRACTITIONER_PREFIX}' + d.practitioner_id
                THEN '{RULE_SILKEBORGDATA_SUPERSEDED_KEPT}'
            ELSE '{RULE_SILKEBORGDATA_OWN_PERSON}'
        END
    FROM #silkeborgdata d
    OUTER APPLY (
        SELECT TOP 1 sp.clean_code_Personale
        FROM #silkeborgdata s
        JOIN #silkeborgdata_person sp ON sp.practitioner_id = s.practitioner_id
        WHERE s.is_live = 1 AND s.cpr_previous = d.cpr
        ORDER BY s.practitioner_id
    ) f
    LEFT JOIN [bridge].[PersonaleKonto] prev ON prev.bk_practitioner_id = d.practitioner_id
    WHERE d.is_live = 0;

    DROP TABLE IF EXISTS #raekke;

    SELECT
        k.practitioner_id, CAST(1 AS BIT) AS er_epj, k.is_live, k.active,
        k.name_text, k.name_family, k.name_given, k.last_updated,
        kp.clean_code_Personale, kp.regel
    INTO #raekke
    FROM #konto k
    JOIN #konto_person kp ON kp.practitioner_id = k.practitioner_id
    UNION ALL
    SELECT
        s.practitioner_id, CAST(0 AS BIT), s.is_live, s.active,
        s.name_text, s.name_family, s.name_given, s.last_updated,
        sp.clean_code_Personale, sp.regel
    FROM #silkeborgdata s
    JOIN #silkeborgdata_person sp ON sp.practitioner_id = s.practitioner_id;
"""

BUILD_SQL = f"""
    DROP TABLE IF EXISTS [stg].[bridge_PersonaleKonto];

    SELECT
        CAST(p.practitioner_id AS NVARCHAR(255)) AS bk_practitioner_id,
        CAST(p.identifier_staff AS NVARCHAR(64)) COLLATE {EXACT_MATCH_COLLATION}
            AS bk_identifier_staff,
        CAST(p.source_table AS NVARCHAR(100)) AS bk_source_table,
        r.clean_code_Personale,
        CAST(CASE WHEN p.dw_is_deleted <> 0 THEN 1 ELSE 0 END AS BIT) AS dw_is_deleted
    INTO [stg].[bridge_PersonaleKonto]
    FROM [fhir].[Practitioner] p
    JOIN #raekke r ON r.practitioner_id = p.practitioner_id;

    CREATE UNIQUE CLUSTERED INDEX IX_stg_bridge_PersonaleKonto_bk_practitioner_id
    ON [stg].[bridge_PersonaleKonto](bk_practitioner_id);

    DROP TABLE IF EXISTS [stg].[dim_Personale];

    WITH navn AS (
        SELECT
            clean_code_Personale, name_text, name_family, name_given,
            ROW_NUMBER() OVER (
                PARTITION BY clean_code_Personale
                ORDER BY is_live DESC, er_epj DESC, active DESC,
                         last_updated DESC, practitioner_id ASC
            ) AS rn
        FROM #raekke
    ),
    samlet AS (
        SELECT
            clean_code_Personale,
            SUM(CASE WHEN er_epj = 1 AND is_live = 1 THEN 1 ELSE 0 END) AS antal_epj_konti,
            SUM(CASE WHEN er_epj = 1 AND is_live = 1 AND active = 1 THEN 1 ELSE 0 END)
                AS antal_aktive_epj_konti,
            MAX(CASE WHEN is_live = 1 AND active = 1 THEN 1 ELSE 0 END) AS active,
            MAX(CASE WHEN er_epj = 0 AND is_live = 1 THEN 1 ELSE 0 END)
                AS koblet_til_silkeborgdata,
            MAX(CASE WHEN er_epj = 0 AND is_live = 1 AND active = 1 THEN 1 ELSE 0 END)
                AS aktiv_i_silkeborgdata,
            MAX(CASE WHEN is_live = 1 THEN 1 ELSE 0 END) AS har_levende_raekke
        FROM #raekke
        GROUP BY clean_code_Personale
    )
    SELECT
        s.clean_code_Personale,
        CAST(CASE WHEN {_is_group_key("s.clean_code_Personale")} THEN N'regionsid'
                  ELSE N'practitioner' END AS NVARCHAR(20)) AS noegle_type,
        CAST(CASE WHEN {_is_group_key("s.clean_code_Personale")}
                  THEN SUBSTRING(s.clean_code_Personale, {len(REGIONSID_PREFIX) + 1}, 64)
                  ELSE NULL END AS NVARCHAR(64)) AS identifier_regionsid,
        CAST(n.name_text AS NVARCHAR(100)) AS name_text,
        CAST(n.name_family AS NVARCHAR(100)) AS name_family,
        CAST(n.name_given AS NVARCHAR(100)) AS name_given,
        CAST(s.active AS BIT) AS active,
        s.antal_epj_konti,
        s.antal_aktive_epj_konti,
        CAST(s.koblet_til_silkeborgdata AS BIT) AS koblet_til_silkeborgdata,
        CAST(s.aktiv_i_silkeborgdata AS BIT) AS aktiv_i_silkeborgdata,
        CAST(1 - s.har_levende_raekke AS BIT) AS dw_is_deleted
    INTO [stg].[dim_Personale]
    FROM samlet s
    JOIN navn n ON n.clean_code_Personale = s.clean_code_Personale AND n.rn = 1;

    CREATE UNIQUE CLUSTERED INDEX IX_stg_dim_Personale_CleanCode
    ON [stg].[dim_Personale](clean_code_Personale);
"""

RULE_COUNTS_SQL = "SELECT regel, COUNT(*) FROM #raekke GROUP BY regel;"

COUNTS_SQL = """
    SELECT
        (SELECT COUNT(*) FROM [stg].[dim_Personale]),
        (SELECT COUNT(*) FROM [stg].[bridge_PersonaleKonto]),
        (SELECT COUNT(*) FROM [stg].[dim_Personale] WHERE noegle_type = N'regionsid'),
        (SELECT COUNT(*) FROM [stg].[dim_Personale] WHERE noegle_type = N'practitioner'),
        (SELECT COUNT(*) FROM [stg].[dim_Personale] WHERE dw_is_deleted = 1),
        (SELECT COUNT(*) FROM #arc_konto WHERE cpr_raw IS NOT NULL AND cpr IS NULL)
            + (SELECT COUNT(*) FROM #silkeborgdata WHERE cpr_raw IS NOT NULL AND cpr IS NULL),
        (SELECT COUNT(*) FROM #konto WHERE cpr_unknown_format = 1 AND active = 1)
            + (SELECT COUNT(*) FROM #silkeborgdata
               WHERE cpr_raw IS NOT NULL AND cpr IS NULL AND is_live = 1 AND active = 1),
        (SELECT COUNT(*) FROM (
            SELECT clean_code_Personale FROM #raekke
            WHERE er_epj = 1 AND is_live = 1
            GROUP BY clean_code_Personale
            HAVING COUNT(DISTINCT name_text) > 1
        ) n),
        (SELECT COUNT(*) FROM (
            SELECT clean_code_Personale FROM #raekke
            WHERE er_epj = 0 AND is_live = 1
            GROUP BY clean_code_Personale
            HAVING COUNT(*) > 1
        ) m);
"""

CLEANUP_SQL = """
    DROP TABLE IF EXISTS #raekke;
    DROP TABLE IF EXISTS #silkeborgdata_person;
    DROP TABLE IF EXISTS #cpr_person;
    DROP TABLE IF EXISTS #epj_person;
    DROP TABLE IF EXISTS #konto_person;
    DROP TABLE IF EXISTS #silkeborgdata;
    DROP TABLE IF EXISTS #konto;
    DROP TABLE IF EXISTS #arc_konto;
"""


@asset(
    key=AssetKey(["personale", "stg_dim_Personale"]),
    group_name="personale_staging",
    compute_kind="mssql",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    deps=[
        AssetKey(["staging_infra_shared_dimensions"]),
        AssetKey(["sof_practitioner_dfm"]),
        AssetKey(["arc_epji_practitioner"]),
        AssetKey(["arc_epji_practitioner_identifier"]),
    ],
    tags={"domain": "personale", "layer": "dim", "entity": "personale"},
    description=(
        "Dimension staging for dim.Personale, full rebuild: groups the EPJ accounts and "
        "SilkeborgData persons in fhir.Practitioner into staff persons by RegionsId, with "
        "CPR (read in temp tables only) to place accounts without RegionsId and "
        "SilkeborgData persons. Writes stg.bridge_PersonaleKonto (one row per "
        "fhir.Practitioner row) and stg.dim_Personale (one row per person)."
    ),
)
def stg_dim_Personale(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Full rebuild of stg.bridge_PersonaleKonto and stg.dim_Personale from fhir.Practitioner."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "stg", "dim_Personale", dagster_run_id=context.run_id, mode=config.mode
    )

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(SOURCE_CHECK_SQL)
                live_epj_rows, unknown_source_rows = (int(v or 0) for v in cursor.fetchone())
                if live_epj_rows == 0:
                    raise ValueError(
                        "stg_dim_Personale: fhir.Practitioner has no live EPJ account. "
                        "The source is empty; refusing to rebuild the persons."
                    )
                if unknown_source_rows:
                    raise ValueError(
                        f"stg_dim_Personale: {unknown_source_rows} fhir.Practitioner rows have "
                        "a source_table this staging does not know how to place."
                    )

                cursor.execute(ARCHIVE_ACCOUNTS_SQL)
                cursor.execute(DUPLICATE_CODES_SQL)
                duplicate_codes = int(cursor.fetchone()[0] or 0)
                if duplicate_codes:
                    raise ValueError(
                        f"stg_dim_Personale: {duplicate_codes} staff codes are held by more "
                        "than one live row in arc.epji_practitioner."
                    )

                cursor.execute(ROWS_SQL)
                cursor.execute(ACCOUNT_PERSON_SQL)
                cursor.execute(SILKEBORGDATA_PERSON_SQL)
                cursor.execute(BUILD_SQL)
                conn.commit()

                cursor.execute(RULE_COUNTS_SQL)
                by_rule = {rule: 0 for rule in RULES}
                for rule, count in cursor.fetchall():
                    by_rule[rule] = int(count)

                cursor.execute(COUNTS_SQL)
                (
                    persons,
                    bridge_rows,
                    persons_regionsid,
                    persons_without_regionsid,
                    persons_deleted,
                    cpr_unknown_format,
                    cpr_unknown_format_active,
                    persons_multiple_names,
                    persons_multiple_silkeborgdata,
                ) = (int(v or 0) for v in cursor.fetchone())

                cursor.execute(CLEANUP_SQL)
                conn.commit()
            finally:
                cursor.close()

        silkeborgdata_multiple_groups_chosen = (
            by_rule[RULE_SILKEBORGDATA_GROUPS_ONE_ACTIVE]
            + by_rule[RULE_SILKEBORGDATA_GROUPS_SEVERAL_ACTIVE]
            + by_rule[RULE_SILKEBORGDATA_GROUPS_NONE_ACTIVE]
        )
        context.log.info(
            f"stg.dim_Personale: {persons} persons ({persons_regionsid} by RegionsId, "
            f"{persons_without_regionsid} without, {persons_deleted} without a live row), "
            f"{bridge_rows} rows in stg.bridge_PersonaleKonto. EPJ accounts: "
            f"{by_rule[RULE_ACCOUNT_REGIONSID]} by RegionsId, "
            f"{by_rule[RULE_ACCOUNT_FALLBACK_CPR]} joined a group by CPR, "
            f"{by_rule[RULE_ACCOUNT_SHARED_CPR]} kept apart by a shared CPR, "
            f"{by_rule[RULE_ACCOUNT_DELETED_KEPT]} deleted accounts kept their person, "
            f"{by_rule[RULE_ACCOUNT_OWN_PERSON]} their own person. SilkeborgData rows: "
            f"{by_rule[RULE_SILKEBORGDATA_ONE_GROUP]} in one group, "
            f"{silkeborgdata_multiple_groups_chosen} chosen among several groups "
            f"({by_rule[RULE_SILKEBORGDATA_GROUPS_ONE_ACTIVE]} one active, "
            f"{by_rule[RULE_SILKEBORGDATA_GROUPS_SEVERAL_ACTIVE]} several active, "
            f"{by_rule[RULE_SILKEBORGDATA_GROUPS_NONE_ACTIVE]} none active), "
            f"{by_rule[RULE_SILKEBORGDATA_ACCOUNT_PERSON]} on an ungrouped account, "
            f"{by_rule[RULE_SILKEBORGDATA_SUPERSEDED_FOLLOWED]} superseded rows followed, "
            f"{by_rule[RULE_SILKEBORGDATA_SUPERSEDED_KEPT]} kept, "
            f"{by_rule[RULE_SILKEBORGDATA_OWN_PERSON]} their own person. "
            f"{persons_multiple_names} persons with several names. "
            f"{cpr_unknown_format} CPR values have an unknown format and link nothing "
            f"({cpr_unknown_format_active} on active rows)."
        )
        if cpr_unknown_format_active or persons_multiple_silkeborgdata:
            context.log.warning(
                f"stg.dim_Personale: {cpr_unknown_format_active} CPR values on active rows have "
                f"an unknown format and link nothing; {persons_multiple_silkeborgdata} persons "
                "hold more than one live SilkeborgData row."
            )
        if by_rule[RULE_ACCOUNT_SHARED_CPR]:
            context.log.warning(
                f"stg.dim_Personale: {by_rule[RULE_ACCOUNT_SHARED_CPR]} live EPJ accounts "
                "without a RegionsId share their CPR with another such account and a RegionsId "
                "group; each became its own person instead of joining the group."
            )
        dfm.complete_dfm_run(run_ctx.log_id, checkpoint_after=None, rows_affected=persons)
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=type(exc).__name__)
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.dim_Personale, stg.bridge_PersonaleKonto",
            "row_count": persons,
            "bridge_rows": bridge_rows,
            "persons_regionsid": persons_regionsid,
            "persons_without_regionsid": persons_without_regionsid,
            "persons_without_live_row": persons_deleted,
            **by_rule,
            "silkeborgdata_multiple_groups_chosen": silkeborgdata_multiple_groups_chosen,
            "cpr_unknown_format": cpr_unknown_format,
            "cpr_unknown_format_active": cpr_unknown_format_active,
            "persons_multiple_names": persons_multiple_names,
            "persons_multiple_silkeborgdata": persons_multiple_silkeborgdata,
            "source_tables": (
                f"fhir.Practitioner, {EPJI_ARCHIVE_TABLE}, {EPJI_IDENTIFIER_ARCHIVE_TABLE}"
            ),
            "grain": "one row per staff person (REGIONSID_ or PRACTITIONER_ key)",
            "mode": config.mode,
        }
    )
