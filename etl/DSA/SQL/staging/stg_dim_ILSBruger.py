# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: ILSBruger (Dimension Layer)

The ILS user master (dbo.zz_oper) staged at one row per user initials
(er_udledt = 0). zz_oper is a small full-load reference table, so its users are
rebuilt in full on every run.

The same table also holds the derived-user candidates (er_udledt = 1): user values
on the ILS transactions (UDLEDT_KILDER) that match no user's initials or bruger_id
and are short enough to be initials (at most ILSBRUGER_MAX_LAENGDE characters, no
comma). A candidate gets the value as initials, active = 0 and the alphabetically
first archive table it was seen in as source_table. Candidates follow
dim.ILSBruger's checkpoint minus UDLEDT_MARGEN_DAGE days, except the archives in
UDLEDT_ALTID_FULDT (lev, lafth, vare), which are always read in full because their
dims restage unchanged rows (etl/docs/contracts/beslutningslog_ilsbruger.md gives the
reason). The asset has no checkpoint of its own.

Grain: bd_init, the key the user columns of the other ILS tables refer to.
bd_oprid, the general user ID across systems, is carried twice: as bruger_id
(upper-cased and trimmed, for lookups such as ordh.bd_oprid) and as
identifier_staff (long-form staff codes reduced to their short form). bd_primafd is
the user's primary hospital as an ILS sgh code; its name comes from dbo.sgh.

A user without initials is not staged. Should two rows share initials, the
active one wins, then the latest sysdato, then pro2modified.

Lookup helpers, shared by every chain that resolves an ILS user. The joins and
sql_clean_code_ilsbruger take a value built with sql_ilsbruger_vaerdi, and the joins
need ILSBRUGER_OPSLAG_CTES in the same query:

- sql_join_ilsbruger_initialrolle: initials first, then bruger_id. For columns that
  hold initials (login IDs stood in for them until 2020-06-16).
- sql_join_ilsbruger_kaskade: bruger_id first, then initials. For ordh.bd_oprid and
  indkob.godkbruger.
- sql_clean_code_ilsbruger: the clean code of the matched user, else the one a
  derived user gets from the value (NULL when the value is not a candidate, so the
  role's key becomes -1).
- check_ilsbruger_mapped (DSA.SQL.common.ilsbruger_map_guard): the fact or dimension
  asset fails when a staged clean code has no row in map.ILSBruger.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, RetryPolicy, asset
from DSA.SQL.common.cpr_form_sql import sql_mask_cpr_form
from DSA.SQL.common.ils_clean_code_shared import sql_norm_code
from DSA.SQL.common.staff_identifier_sql import sql_staff_identifier

SOURCE_TABLE = "ils_zz_oper"
ILSBRUGER_PREFIX = "ILSBRUGER_"
# dim.ILSBruger.initialer is NVARCHAR(6); a longer value is not initials, and a CPR number
# never becomes a derived user.
ILSBRUGER_MAX_LAENGDE = 6

# The row that wins for a set of initials. Columns as src below names them;
# other stagings that resolve a user from arc.ils_zz_oper rank with the same rule.
WINNER_ORDER = """CASE WHEN active = 1 THEN 0 ELSE 1 END,
                         sysdato DESC,
                         pro2modified DESC,
                         prrowid ASC"""


def sql_initialer(column: str) -> str:
    """The initials as the grain keys them; DROPPED_SQL counts with the same rule."""
    return f"UPPER({sql_norm_code(column)})"


def sql_bruger_id(column: str) -> str:
    """bd_oprid as bruger_id holds it."""
    return f"UPPER({sql_norm_code(column)})"


ILSBRUGER_OPSLAG_CTES = f"""zz AS (
        SELECT
            {sql_initialer("z.bd_init")} AS initialer,
            {sql_bruger_id("z.bd_oprid")} AS bruger_id,
            z.bd_aktiv AS active,
            z.sysdato,
            z.pro2modified,
            z.prrowid
        FROM [arc].[ils_zz_oper] z
    ),
    -- rn = 1 is the row BUILD_SQL stages for the initials.
    bruger AS (
        SELECT
            zz.*,
            ROW_NUMBER() OVER (
                PARTITION BY initialer
                ORDER BY {WINNER_ORDER}
            ) AS rn
        FROM zz
        WHERE initialer IS NOT NULL
    ),
    -- rn_id = 1 is one user per bruger_id, ranked the same way.
    bruger_id_vinder AS (
        SELECT
            bruger.bruger_id,
            bruger.initialer,
            ROW_NUMBER() OVER (
                PARTITION BY bruger.bruger_id
                ORDER BY {WINNER_ORDER}
            ) AS rn_id
        FROM bruger
        WHERE bruger.rn = 1
          AND bruger.bruger_id IS NOT NULL
    )"""


def sql_join_ilsbruger_kaskade(value_sql: str, alias: str) -> str:
    """LEFT JOINs on bruger_id, else on initials (``{alias}_id``/``{alias}_init``)."""
    return f"""LEFT JOIN bruger_id_vinder {alias}_id
        ON {alias}_id.rn_id = 1
       AND {alias}_id.bruger_id = {value_sql}
    LEFT JOIN bruger {alias}_init
        ON {alias}_id.initialer IS NULL
       AND {alias}_init.rn = 1
       AND {alias}_init.initialer = {value_sql}"""


def sql_ilsbruger_vaerdi(column: str) -> str:
    """The value every user role looks up with, and derived users are made of."""
    return sql_mask_cpr_form(sql_initialer(column))


def sql_ilsbruger_kandidat(value_sql: str) -> str:
    """``value_sql`` when a derived user would get it (short, not a list); NULL otherwise."""
    return (
        f"CASE WHEN LEN({value_sql}) <= {ILSBRUGER_MAX_LAENGDE} "
        f"AND CHARINDEX(',', {value_sql}) = 0 THEN {value_sql} END"
    )


def sql_join_ilsbruger_initialrolle(value_sql: str, alias: str) -> str:
    """LEFT JOINs on initials, else on bruger_id (``{alias}_init``/``{alias}_id``)."""
    return f"""LEFT JOIN bruger {alias}_init
        ON {alias}_init.rn = 1
       AND {alias}_init.initialer = {value_sql}
    LEFT JOIN bruger_id_vinder {alias}_id
        ON {alias}_init.initialer IS NULL
       AND {alias}_id.rn_id = 1
       AND {alias}_id.bruger_id = {value_sql}"""


def sql_clean_code_ilsbruger(alias: str, value_sql: str) -> str:
    """clean_code_ILSBruger after either role join; the derived user's when nobody matched."""
    return (
        f"'{ILSBRUGER_PREFIX}' + COALESCE({alias}_id.initialer, {alias}_init.initialer, "
        f"{sql_ilsbruger_kandidat(value_sql)})"
    )


BUILD_SQL = f"""
    DROP TABLE IF EXISTS [stg].[dim_ILSBruger];

    ;WITH src AS (
        SELECT
            {sql_initialer("z.bd_init")} AS initialer,
            {sql_bruger_id("z.bd_oprid")} AS bruger_id,
            {sql_staff_identifier("z.bd_oprid")} AS identifier_staff,
            NULLIF(LTRIM(RTRIM(z.bd_navn)), '') AS name_text,
            z.bd_aktiv AS active,
            {sql_norm_code("z.bd_primafd")} AS primaer_sygehus,
            z.sysdato,
            z.pro2modified,
            z.prrowid
        FROM [arc].[ils_zz_oper] z
    ),
    ranked AS (
        SELECT
            src.*,
            ROW_NUMBER() OVER (
                PARTITION BY initialer
                ORDER BY {WINNER_ORDER}
            ) AS rn
        FROM src
        WHERE initialer IS NOT NULL
    )
    SELECT
        CAST('{ILSBRUGER_PREFIX}' + initialer AS NVARCHAR(100)) AS clean_code_ILSBruger,
        CAST(initialer AS NVARCHAR(6)) AS initialer,
        CAST(bruger_id AS NVARCHAR(20)) AS bruger_id,
        CAST(identifier_staff AS NVARCHAR(50)) AS identifier_staff,
        CAST(name_text AS NVARCHAR(60)) AS name_text,
        active,
        CAST(primaer_sygehus AS NVARCHAR(16)) AS primaer_sygehus,
        CAST(sgh.navn AS NVARCHAR(80)) AS primaer_sygehus_navn,
        CAST(N'{SOURCE_TABLE}' AS NVARCHAR(100)) AS source_table,
        CAST(0 AS BIT) AS er_udledt
    INTO [stg].[dim_ILSBruger]
    FROM ranked
    -- arc.ils_sgh is keyed on prrowid, so pick one row per sgh deterministically.
    OUTER APPLY (
        SELECT TOP 1 NULLIF(LTRIM(RTRIM(s.navn)), '') AS navn
        FROM [arc].[ils_sgh] s
        WHERE {sql_norm_code("s.sgh")} = ranked.primaer_sygehus
        ORDER BY s.sysdato DESC, s.pro2modified DESC, s.prrowid ASC
    ) sgh
    WHERE ranked.rn = 1;
"""

# The archive tables and user columns derived users are made from, by table.
UDLEDT_KILDER: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("ils_indkob", ("bruger", "godkbruger")),
    ("ils_lafth", ("bruger",)),
    ("ils_lev", ("oprbruger", "bruger")),
    ("ils_ordh", ("bruger", "bd_oprid")),
    ("ils_ordvare", ("oprini", "bruger")),
    ("ils_ordvlev", ("bruger",)),
    ("ils_udlev", ("bruger",)),
    ("ils_vare", ("oprbruger",)),
)

# A delta run reads archive rows changed since this many days before dim.ILSBruger's
# checkpoint, so a row archived while the chain runs is read by the next run.
UDLEDT_MARGEN_DAGE: int = 2

# Read in full in delta runs too: their dims restage unchanged rows (beslutningslog_ilsbruger.md).
UDLEDT_ALTID_FULDT: frozenset[str] = frozenset({"ils_lev", "ils_lafth", "ils_vare"})
_ALTID_FULDT_TEKST = ", ".join(f"arc.{table}" for table in sorted(UDLEDT_ALTID_FULDT))

# One row per archive table and distinct user value. Created in a batch of its own,
# without parameters: a temp table created inside a parameterised batch (run via
# sp_executesql) is dropped when that batch ends, and AFVIST_SQL reads it afterwards.
# COLLATE DATABASE_DEFAULT: the lookups compare vaerdi with arc.ils_zz_oper, and a
# #table otherwise takes tempdb's collation.
VAERDIER_TABLE_SQL = """
    DROP TABLE IF EXISTS #ILSBruger_vaerdier;

    CREATE TABLE #ILSBruger_vaerdier (
        source_table NVARCHAR(100) COLLATE DATABASE_DEFAULT NOT NULL,
        vaerdi       NVARCHAR(100) COLLATE DATABASE_DEFAULT NOT NULL
    );
"""

# The values that match no user, neither on initials nor on bruger_id. The match does
# not depend on the role's lookup order, so the initials-role join serves every role.
_VAERDIER_UDEN_MATCH = f"""FROM #ILSBruger_vaerdier v
    {sql_join_ilsbruger_initialrolle("v.vaerdi", "z")}
    WHERE z_init.initialer IS NULL
      AND z_id.initialer IS NULL"""


def build_udledt_sql(delta: bool) -> str:
    """Fill #ILSBruger_vaerdier and stage the derived-user candidates (er_udledt = 1).

    Runs after BUILD_SQL and VAERDIER_TABLE_SQL, before INDEX_SQL. Each archive table
    is scanned once for all its user columns. With ``delta`` the batch binds one
    parameter, dim.ILSBruger's checkpoint, and reads only the rows whose
    dw_timestamp_update is later than UDLEDT_MARGEN_DAGE days before it, except in the
    UDLEDT_ALTID_FULDT archives, which it always reads in full; otherwise it reads
    every archive row. A candidate gets the value as initials, active = 0 and,
    as source_table, the alphabetically first table the value was seen in.
    """
    fra = (
        f"DECLARE @fra DATETIME2 = DATEADD(DAY, -{UDLEDT_MARGEN_DAGE}, CAST(? AS DATETIME2));"
        if delta
        else ""
    )

    def delta_filter(table: str) -> str:
        if delta and table not in UDLEDT_ALTID_FULDT:
            return "\n          AND t.dw_timestamp_update > @fra"
        return ""

    vaerdier = "\n        UNION ALL\n".join(
        f"""        SELECT DISTINCT N'{table}', v.vaerdi
        FROM [arc].[{table}] t
        CROSS APPLY (VALUES {", ".join(f"(t.[{column}])" for column in columns)}) r (raa)
        CROSS APPLY (SELECT {sql_ilsbruger_vaerdi("r.raa")} AS vaerdi) v
        WHERE v.vaerdi IS NOT NULL{delta_filter(table)}"""
        for table, columns in UDLEDT_KILDER
    )
    return f"""
    {fra}
    SET NOCOUNT ON;

    -- RECOMPILE: a local @fra would get a guessed selectivity and scan the archives.
    INSERT INTO #ILSBruger_vaerdier (source_table, vaerdi)
{vaerdier}
    OPTION (RECOMPILE);

    -- The candidate filter leaves only values that are their own candidate.
    ;WITH {ILSBRUGER_OPSLAG_CTES}
    INSERT INTO [stg].[dim_ILSBruger] (
        clean_code_ILSBruger, initialer, active, source_table, er_udledt
    )
    SELECT
        '{ILSBRUGER_PREFIX}' + v.vaerdi,
        v.vaerdi,
        0,
        MIN(v.source_table),
        1
    {_VAERDIER_UDEN_MATCH}
      AND {sql_ilsbruger_kandidat("v.vaerdi")} IS NOT NULL
    GROUP BY v.vaerdi;
"""


INDEX_SQL = """
    CREATE UNIQUE CLUSTERED INDEX IX_stg_dim_ILSBruger_CleanCode
    ON [stg].[dim_ILSBruger](clean_code_ILSBruger);
"""

# Rows the grain drops: no initials at all, or a second row for the same initials.
DROPPED_SQL = f"""
    SELECT
        SUM(CASE WHEN {sql_norm_code("bd_init")} IS NULL THEN 1 ELSE 0 END),
        COUNT({sql_norm_code("bd_init")})
            - COUNT(DISTINCT {sql_initialer("bd_init")})
    FROM [arc].[ils_zz_oper];
"""

# Lossy or missing lookups, counted so they do not pass silently: hospital codes
# with no dbo.sgh name (e.g. '*'), long-form staff codes reduced to their short
# form, and users without bd_oprid. Candidates have none of these attributes.
LOOKUP_GAPS_SQL = """
    SELECT
        SUM(CASE WHEN primaer_sygehus IS NOT NULL AND primaer_sygehus_navn IS NULL
                 THEN 1 ELSE 0 END),
        SUM(CASE WHEN identifier_staff <> bruger_id THEN 1 ELSE 0 END),
        SUM(CASE WHEN bruger_id IS NULL THEN 1 ELSE 0 END)
    FROM [stg].[dim_ILSBruger]
    WHERE er_udledt = 0;
"""

STAGED_SQL = """
    SELECT
        SUM(CASE WHEN er_udledt = 0 THEN 1 ELSE 0 END),
        SUM(CASE WHEN er_udledt = 1 THEN 1 ELSE 0 END)
    FROM [stg].[dim_ILSBruger];
"""

# Per archive table, the distinct values without a match that cannot become a derived
# user (over ILSBRUGER_MAX_LAENGDE characters, CPR form included, or a list); the
# roles give -1 for them. #ILSBruger_vaerdier holds each value once per table.
AFVIST_SQL = f"""
    ;WITH {ILSBRUGER_OPSLAG_CTES}
    SELECT v.source_table, COUNT(*)
    {_VAERDIER_UDEN_MATCH}
      AND {sql_ilsbruger_kandidat("v.vaerdi")} IS NULL
    GROUP BY v.source_table;
"""


@asset(
    key=AssetKey(["erp", "stg_dim_ILSBruger"]),
    group_name="erp_staging",
    compute_kind="mssql",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    deps=[
        AssetKey(["arc_ils_zz_oper"]),
        AssetKey(["arc_ils_sgh"]),
        *[AssetKey([f"arc_{table}"]) for table, _ in UDLEDT_KILDER],
    ],
    tags={
        "domain": "erp",
        "layer": "dim",
        "source": "ils",
        "entity": "ilsbruger",
    },
    description=(
        "Dimension staging for the ILS user master (arc.ils_zz_oper), full rebuild "
        "at one row per initials, with bd_oprid as identifier_staff in short "
        "staff-code form, plus derived-user candidates from the user values on the "
        f"ILS transactions (dim.ILSBruger's delta, except {_ALTID_FULDT_TEKST}, which "
        "are always read in full). Feeds map.ILSBruger and dim.ILSBruger."
    ),
)
def stg_dim_ILSBruger(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Rebuild stg.dim_ILSBruger: every zz_oper user, plus the derived-user candidates.

    The zz_oper part (er_udledt = 0) is always built in full. The candidates
    (er_udledt = 1) follow dim.ILSBruger's checkpoint: full_load, or a first run
    without a checkpoint, reads every row of the UDLEDT_KILDER archives; every other
    mode reads the rows changed since UDLEDT_MARGEN_DAGE days before the checkpoint,
    except the UDLEDT_ALTID_FULDT archives (lev, lafth, vare), which are always read
    in full. This asset has no checkpoint of its own. Restaging a candidate
    dim.ILSBruger already holds does no harm: dim_ILSBruger inserts only the new ones.
    """

    dfm = DfmManager(mssql_target_staging, context)
    checkpoint = None if config.mode == "full_load" else dfm.get_checkpoint("dim", "ILSBruger")
    run_ctx = dfm.start_dfm_run(
        "stg", "dim_ILSBruger", dagster_run_id=context.run_id, mode=config.mode
    )
    candidate_window = (
        "every archive row"
        if checkpoint is None
        else (
            f"dw_timestamp_update > {checkpoint} - {UDLEDT_MARGEN_DAGE} days, "
            f"except {_ALTID_FULDT_TEKST} (read in full)"
        )
    )
    context.log.info(f"Derived-user candidates read {candidate_window}")

    zz_oper_rows = 0
    candidate_rows = 0
    without_initials = 0
    duplicate_initials = 0
    sygehus_without_name = 0
    identifier_staff_reduced = 0
    without_bruger_id = 0
    rejected_by_source: dict[str, int] = {}

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(BUILD_SQL)
                cursor.execute(VAERDIER_TABLE_SQL)
                if checkpoint is None:
                    cursor.execute(build_udledt_sql(delta=False))
                else:
                    cursor.execute(build_udledt_sql(delta=True), (checkpoint,))
                cursor.execute(INDEX_SQL)
                conn.commit()

                cursor.execute(STAGED_SQL)
                staged = cursor.fetchone()
                zz_oper_rows = staged[0] or 0
                candidate_rows = staged[1] or 0

                cursor.execute(DROPPED_SQL)
                dropped = cursor.fetchone()
                without_initials = dropped[0] or 0
                duplicate_initials = dropped[1] or 0

                cursor.execute(LOOKUP_GAPS_SQL)
                gaps = cursor.fetchone()
                sygehus_without_name = gaps[0] or 0
                identifier_staff_reduced = gaps[1] or 0
                without_bruger_id = gaps[2] or 0

                cursor.execute(AFVIST_SQL)
                rejected = {row[0]: row[1] for row in cursor.fetchall()}
                rejected_by_source = {table: rejected.get(table, 0) for table, _ in UDLEDT_KILDER}

                cursor.execute("DROP TABLE IF EXISTS #ILSBruger_vaerdier;")
            finally:
                cursor.close()

        context.log.info(
            f"stg.dim_ILSBruger: {zz_oper_rows} zz_oper users "
            f"({without_initials} source rows without initials, "
            f"{duplicate_initials} duplicate initials collapsed, "
            f"{sygehus_without_name} with a primaer_sygehus code not in arc.ils_sgh, "
            f"{identifier_staff_reduced} long-form staff codes reduced, "
            f"{without_bruger_id} without bd_oprid), "
            f"{candidate_rows} derived-user candidates"
        )
        context.log.info(
            "Values without a match that cannot become a derived user (the role gets -1), "
            f"by source: {rejected_by_source}"
        )
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=None, rows_affected=zz_oper_rows + candidate_rows
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "stg.dim_ILSBruger",
            "row_count": zz_oper_rows + candidate_rows,
            "zz_oper_rows": zz_oper_rows,
            "candidate_rows": candidate_rows,
            "rejected_values_by_source": rejected_by_source,
            "candidate_window": candidate_window,
            "source_rows_without_initials": without_initials,
            "duplicate_initials_collapsed": duplicate_initials,
            "primaer_sygehus_without_name": sygehus_without_name,
            "identifier_staff_reduced": identifier_staff_reduced,
            "without_bruger_id": without_bruger_id,
            "source_tables": ", ".join(
                ["arc.ils_zz_oper", "arc.ils_sgh"] + [f"arc.{table}" for table, _ in UDLEDT_KILDER]
            ),
            "grain": "clean_code_ILSBruger (one row per ILS user initials or derived user)",
            "mode": config.mode,
        }
    )
