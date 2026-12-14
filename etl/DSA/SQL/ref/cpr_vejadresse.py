# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""ref.CPRAdresseUUID and ref.CPRVejadresse — street and postcode for CPR's historical addresses.

CPR's historical addresses (023) carry the address UUID and the road code but no street name or
postcode. Every run reads the current addresses of all persons (002 with the street name and the
UUID, 003 with the postcode) and adds or corrects the rows of both tables; nothing is removed, so
an address keeps its street after its last resident has moved. The register contribution looks a
historical address up on its UUID, and on its road code only when the UUID gives no street.
"""

import dagster as dg
from core.resources import MSSQLResource
from DSA.SQL.ref.kommune_to_populationsansvar import kommunekode_key_sql, malformed_kommunekode_sql
from DSI.csv_files.cpr_publication import UnpublishedCPRDelivery, published_cpr
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

ADDRESS_TABLE = "[ref].[CPRAdresseUUID]"
ROAD_TABLE = "[ref].[CPRVejadresse]"
ADDRESS_SNAPSHOT = "#cpr_adresse_uuid"
ROAD_SNAPSHOT = "#cpr_vejadresse"
SOURCE_TABLES = "arc.cpr_002_adresse, arc.cpr_003_klarskriftadresse"
LOOKUP_TABLES_EXIST_SQL = (
    f"SELECT CASE WHEN OBJECT_ID(N'{ADDRESS_TABLE}', N'U') IS NOT NULL "
    f"AND OBJECT_ID(N'{ROAD_TABLE}', N'U') IS NOT NULL THEN 1 ELSE 0 END"
)
# CPR's codes for an unknown address, no fixed abode, abroad and the like; not roads.
FIRST_PLACEHOLDER_ROAD = 9900
_VALUES = ("vejnavn", "postnr", "postdistrikt")


def lookup_tables_exist(mssql: MSSQLResource) -> bool:
    """True once staging_infra_ref has created both tables."""
    with mssql.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(LOOKUP_TABLES_EXIST_SQL)
            return bool(cursor.fetchone()[0])
        finally:
            cursor.close()


def lookup_tables_filled(mssql: MSSQLResource) -> bool:
    """True once both tables exist and ref_cpr_vejadresse has filled the road table."""
    if not lookup_tables_exist(mssql):
        return False
    with mssql.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(
                f"SELECT CASE WHEN EXISTS (SELECT 1 FROM {ROAD_TABLE}) THEN 1 ELSE 0 END"
            )
            return bool(cursor.fetchone()[0])
        finally:
            cursor.close()


def address_key(adresse_uuid: object) -> str | None:
    """The address table's key: the UUID trimmed and in lower case."""
    text = str(adresse_uuid).strip().lower() if adresse_uuid is not None else ""
    return text or None


def road_key(kommunekode: object, vejkode: object, husnummer: object = "") -> str | None:
    """The road table's key: municipality and road code as four digits, the house number trimmed.

    None for a missing or zero code and for CPR's placeholder codes from 9900.
    """

    def code(value: object) -> str | None:
        text = str(value).strip() if value is not None else ""
        return text.zfill(4) if text.isdigit() and len(text) <= 4 else None

    kommune, vej = code(kommunekode), code(vejkode)
    if kommune is None or vej is None or set(kommune + vej) == {"0"}:
        return None
    if int(vej) >= FIRST_PLACEHOLDER_ROAD:
        return None
    return kommune + vej + (str(husnummer).strip().upper() if husnummer is not None else "")


_CURRENT_ADDRESSES = f"""
    WITH adresse AS (
        SELECT NULLIF(LOWER(LTRIM(RTRIM(a.adresse_uuid))), N'') AS adresse_uuid,
               {kommunekode_key_sql("LTRIM(RTRIM(a.komkod))")} AS kommunekode,
               {kommunekode_key_sql("LTRIM(RTRIM(a.vejkod))")} AS vejkode,
               UPPER(LTRIM(RTRIM(ISNULL(a.husnr, N'')))) AS husnummer,
               NULLIF(LTRIM(RTRIM(a.vejnvn)), N'') AS vejnavn,
               NULLIF(LTRIM(RTRIM(k.postnr)), N'') AS postnr,
               NULLIF(LTRIM(RTRIM(k.postdisttxt)), N'') AS postdistrikt
        FROM [arc].[cpr_002_adresse] AS a
        LEFT JOIN [arc].[cpr_003_klarskriftadresse] AS k
            ON k.pnr = a.pnr AND k.dw_is_deleted = 0
        WHERE a.dw_is_deleted = 0
    )"""

# One row per address UUID; street and postcode only when its residents agree on one.
ADDRESS_SNAPSHOT_SQL = f"""{_CURRENT_ADDRESSES}
    SELECT adresse_uuid,
           CASE WHEN COUNT(DISTINCT vejnavn) = 1 THEN MAX(vejnavn) END AS vejnavn,
           CASE WHEN COUNT(DISTINCT postnr) = 1 THEN MAX(postnr) END AS postnr,
           CASE WHEN COUNT(DISTINCT postnr) = 1 THEN MAX(postdistrikt) END AS postdistrikt
    INTO {ADDRESS_SNAPSHOT}
    FROM adresse
    WHERE adresse_uuid IS NOT NULL
    GROUP BY adresse_uuid;
"""

# One row per road with its name and, when the road has one postcode, that postcode; one row
# per house number with its postcode, when the house number has one.
ROAD_SNAPSHOT_SQL = f"""{_CURRENT_ADDRESSES},
    gyldig AS (
        SELECT * FROM adresse
        WHERE kommunekode IS NOT NULL AND vejkode IS NOT NULL
          AND kommunekode + vejkode <> N'00000000'
          AND vejkode < N'{FIRST_PLACEHOLDER_ROAD}'
    )
    SELECT kommunekode + vejkode AS noegle, kommunekode, vejkode,
           CAST(N'' AS NVARCHAR(4)) AS husnummer,
           CASE WHEN COUNT(DISTINCT vejnavn) = 1 THEN MAX(vejnavn) END AS vejnavn,
           CASE WHEN COUNT(DISTINCT postnr) = 1 THEN MAX(postnr) END AS postnr,
           CASE WHEN COUNT(DISTINCT postnr) = 1 THEN MAX(postdistrikt) END AS postdistrikt
    INTO {ROAD_SNAPSHOT}
    FROM gyldig
    GROUP BY kommunekode, vejkode
    UNION ALL
    SELECT kommunekode + vejkode + husnummer, kommunekode, vejkode, husnummer,
           NULL,
           CASE WHEN COUNT(DISTINCT postnr) = 1 THEN MAX(postnr) END,
           CASE WHEN COUNT(DISTINCT postnr) = 1 THEN MAX(postdistrikt) END
    FROM gyldig
    WHERE husnummer <> N'' AND postnr IS NOT NULL
    GROUP BY kommunekode, vejkode, husnummer;
"""


def _merge_sql(table: str, snapshot: str, key: str, columns: tuple[str, ...]) -> str:
    changed = "\n         OR ".join(
        f"ISNULL(tgt.[{c}], N'') <> ISNULL(src.[{c}], N'') COLLATE DATABASE_DEFAULT"
        for c in _VALUES
    )
    updates = ", ".join(f"[{c}] = src.[{c}]" for c in _VALUES)
    return f"""
    MERGE {table} AS tgt
    USING {snapshot} AS src
        ON tgt.[{key}] = src.[{key}] COLLATE DATABASE_DEFAULT
    WHEN MATCHED AND (
            {changed}
        ) THEN
        UPDATE SET {updates}, [dw_timestamp_update] = {WRITE_TIMESTAMP_UTC}
    WHEN NOT MATCHED BY TARGET THEN
        INSERT ({", ".join(f"[{c}]" for c in columns)})
        VALUES ({", ".join(f"src.[{c}]" for c in columns)});
"""


ADDRESS_MERGE_SQL = _merge_sql(
    ADDRESS_TABLE, ADDRESS_SNAPSHOT, "adresse_uuid", ("adresse_uuid", *_VALUES)
)
ROAD_MERGE_SQL = _merge_sql(
    ROAD_TABLE,
    ROAD_SNAPSHOT,
    "noegle",
    ("noegle", "kommunekode", "vejkode", "husnummer", *_VALUES),
)

# Current addresses whose municipality or road code is filled in but cannot be read.
UNREADABLE_CODES_SQL = """
    SELECT COUNT(*) FROM [arc].[cpr_002_adresse]
    WHERE dw_is_deleted = 0
      AND ({} OR {})
""".format(
    malformed_kommunekode_sql("NULLIF(LTRIM(RTRIM(komkod)), N'')"),
    malformed_kommunekode_sql("NULLIF(LTRIM(RTRIM(vejkod)), N'')"),
)

# Per step: name, table, snapshot, its SQL, the MERGE and the rows without a street.
_STEPS = (
    (
        "address",
        ADDRESS_TABLE,
        ADDRESS_SNAPSHOT,
        ADDRESS_SNAPSHOT_SQL,
        ADDRESS_MERGE_SQL,
        "vejnavn IS NULL",
    ),
    (
        "road",
        ROAD_TABLE,
        ROAD_SNAPSHOT,
        ROAD_SNAPSHOT_SQL,
        ROAD_MERGE_SQL,
        "vejnavn IS NULL AND husnummer = N''",
    ),
)


def _refresh(
    context: dg.AssetExecutionContext, mssql: MSSQLResource, metadata: dict[str, int | str]
) -> None:
    with mssql.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute(UNREADABLE_CODES_SQL)
            unreadable = cursor.fetchone()[0]
            metadata["unreadable_codes"] = unreadable
            if unreadable:
                context.log.warning(
                    "%d current addresses with unreadable codes give no road row",
                    unreadable,
                )
            for name, table, snapshot, snapshot_sql, merge_sql, without_street in _STEPS:
                cursor.execute(f"DROP TABLE IF EXISTS {snapshot}")
                cursor.execute(snapshot_sql)
                cursor.execute(f"SELECT COUNT(*) FROM {snapshot}")
                snapshot_rows = cursor.fetchone()[0]
                cursor.execute(f"SELECT COUNT(*) FROM {snapshot} WHERE {without_street}")
                no_street = cursor.fetchone()[0]
                cursor.execute(merge_sql)
                changed = cursor.rowcount
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                table_rows = cursor.fetchone()[0]
                cursor.execute(f"DROP TABLE IF EXISTS {snapshot}")
                metadata |= {
                    f"{name}_snapshot_rows": snapshot_rows,
                    f"{name}_without_street": no_street,
                    f"{name}_changed": changed,
                    f"{name}_rows": table_rows,
                }
                context.log.info(
                    "%s: %d rows from the current addresses, %d without a street name (none or "
                    "several), %d added or corrected, %d in all",
                    table,
                    snapshot_rows,
                    no_street,
                    changed,
                    table_rows,
                )
            conn.commit()
        finally:
            cursor.close()


@dg.asset(
    name="ref_cpr_vejadresse",
    group_name="ref",
    compute_kind="mssql",
    # staging_infra_ref orders it in full_infrastructure_setup, which creates the tables.
    deps=["arc_cpr", "staging_infra_ref", "staging_infra_source_cpr"],
    tags={"layer": "ref", "module": "shared_dimensions", "domain": "ref"},
    description=(
        "ref.CPRAdresseUUID and ref.CPRVejadresse — street name and postcode per CPR address "
        "UUID, and per road code and house number, from all persons' current addresses (002, "
        "003). Rows are added and corrected, never removed. The register contribution gives the "
        "historical addresses (023) street and postcode from the UUID, otherwise from the road "
        "code."
    ),
)
def ref_cpr_vejadresse(
    context: dg.AssetExecutionContext, mssql_target_staging: MSSQLResource
) -> dg.MaterializeResult:
    metadata: dict[str, int | str] = {
        "source_table": SOURCE_TABLES,
        "target_table": f"{ADDRESS_TABLE}, {ROAD_TABLE}",
    }
    if not lookup_tables_exist(mssql_target_staging):
        context.log.warning(
            "%s and %s do not exist yet; full_infrastructure_setup creates and fills them",
            ADDRESS_TABLE,
            ROAD_TABLE,
        )
        return dg.MaterializeResult(metadata={**metadata, "skipped": "tables not created yet"})
    try:
        # Under the shared lock no delivery is half archived while 002 and 003 are read.
        with published_cpr(mssql_target_staging) as register_exists:
            if not register_exists:
                context.log.warning("No CPR register yet; the lookups stay empty")
                return dg.MaterializeResult(metadata={**metadata, "skipped": "no CPR register"})
            _refresh(context, mssql_target_staging, metadata)
    except UnpublishedCPRDelivery:
        context.log.warning(
            "A CPR delivery is not fully archived; the cpr_ingest_job run that archives it "
            "fills the lookups before the Patient resources"
        )
        return dg.MaterializeResult(metadata={**metadata, "skipped": "unpublished CPR delivery"})
    return dg.MaterializeResult(metadata=metadata)


__all__ = [
    "ADDRESS_TABLE",
    "ROAD_TABLE",
    "address_key",
    "lookup_tables_exist",
    "lookup_tables_filled",
    "ref_cpr_vejadresse",
    "road_key",
]
