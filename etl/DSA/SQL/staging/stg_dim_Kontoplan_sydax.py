# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Staging Asset: Kontoplan from SydAX (Dimension Layer)

One row per FinanskontoId, built from the arc.sydax_* archives:

- the newest version of the account;
- its path in the cost-centre hierarchy (s1-s20), its own omkostningssted,
  afdeling and virksomhedsenhed (kontostrengen), each the current version of the
  key on the account (os_RECID, afd_RECID, ve_RECID). The path rule lives in
  DSA/SQL/common/kontoplan_sti.py;
- its hovedkonto through the link arc.sydax_finanskonto_hovedkonto, and from the
  hovedkonto F1-F3, D1, G1 and, through arc.sydax_finanskonto_gruppering_autoriseret,
  the autoriseret gruppering's text;
- its gruppering, art and ejerforhold.

A link points at versions through version ids (HovedkontoId, G1Id, EjerforholdId).
Staging maps each id to its row's AX key or code and joins on that, so a link to an
older version still finds the current one.
"""

from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from DSA.CodeSystem.okosted.okosted import MAX_LEVELS
from DSA.SQL.common.kontoplan_sti import (
    KONTO_STI_CTES,
    KONTO_STI_FROM,
    STI_BLAD_NUMMER_SQL,
    STI_NIVEAU_SQL,
)
from DSA.SQL.common.okosted_kode import okosted_kode_sql

_NIVEAUER = range(1, MAX_LEVELS + 1)


def _blank_to_null(column: str) -> str:
    return f"NULLIF(LTRIM(RTRIM({column})), '')"


def _version_id_cte(name: str, table: str, version_id: str, key: str) -> str:
    """CTE of the AX key or code that each version id in an archive belongs to."""
    return f"""{name} AS (
        SELECT * FROM (
            SELECT t.[Kildesystem], t.[{version_id}], t.[{key}], ROW_NUMBER() OVER (
                PARTITION BY t.[Kildesystem], t.[{version_id}]
                ORDER BY t.[EndDateTime] DESC, t.[StartDateTime] DESC, t.[{key}]
            ) AS _rn
            FROM [arc].[{table}] t
        ) v WHERE v._rn = 1
    )"""


# (column, expression) for every column of stg.dim_Kontoplan_sydax.
_COLUMNS: list[tuple[str, str]] = [
    (
        "clean_code_Kontoplan",
        "'KONTOPLAN_' + UPPER(LTRIM(RTRIM(REPLACE("
        "CAST(konto.[FinanskontoId] AS NVARCHAR(100)), ' ', ''))))",
    ),
    ("finanskonto_id", "CAST(konto.[FinanskontoId] AS BIGINT)"),
    ("kontonummer", "konto.[Kontonummer]"),
    ("er_lukket", "CAST(konto.[ErLukket] AS BIT)"),
    ("hovedkontonummer", "CAST(hk.[Hovedkontonummer] AS NVARCHAR(20))"),
    ("tekst_hovedkonto", "CAST(hk.[Hovedkontotekst] AS NVARCHAR(60))"),
    ("f1", "CAST(hk.[F1] AS NVARCHAR(50))"),
    ("f2", "CAST(hk.[F2] AS NVARCHAR(50))"),
    ("f3", "CAST(hk.[F3] AS NVARCHAR(50))"),
    ("d1", "CAST(hk.[D1] AS NVARCHAR(50))"),
    ("g1", "CAST(hk.[G1] AS NVARCHAR(50))"),
    ("tekst_f1", "CAST(funk_f1.[FunktionTekst] AS NVARCHAR(255))"),
    ("tekst_f2", "CAST(funk_f2.[FunktionTekst] AS NVARCHAR(255))"),
    ("tekst_f3", "CAST(funk_f3.[FunktionTekst] AS NVARCHAR(255))"),
    ("tekst_d1", "CAST(dr.[D1Tekst] AS NVARCHAR(255))"),
    ("tekst_g1", "CAST(ga.[G1Tekst] AS NVARCHAR(255))"),
    ("g2", "CAST(grp.[Grupperingsnummer] AS NVARCHAR(50))"),
    ("tekst_g2", "CAST(grp.[Grupperingstekst] AS NVARCHAR(255))"),
    ("aktiv_fra_gruppering", "CAST(grp.[AktivFra] AS DATE)"),
    ("aktiv_til_gruppering", "CAST(grp.[AktivTil] AS DATE)"),
    ("suspenderet_gruppering", "CAST(grp.[Suspenderet] AS INT)"),
    ("a1", "CAST(art.[A1] AS NVARCHAR(50))"),
    ("a2", "CAST(art.[A2] AS NVARCHAR(50))"),
    ("tekst_a1", "CAST(art.[Artstekst] AS NVARCHAR(255))"),
    ("tekst_a2", "CAST(art.[Artstekst] AS NVARCHAR(255))"),
    ("aktiv_fra_art", "CAST(art.[AktivFra] AS DATE)"),
    ("aktiv_til_art", "CAST(art.[AktivTil] AS DATE)"),
    ("virksomhedsenhed", "CAST(ve.[VirksomhedsenhedVærdi] AS NVARCHAR(20))"),
    (
        "tekst_virksomhedsenhed",
        "CAST(LTRIM(RTRIM(ve.[VirksomhedsenhedBetegnelse])) AS NVARCHAR(100))",
    ),
    ("afdelingsnummer", "CAST(afd.[Afdelingsnummer] AS NVARCHAR(20))"),
    ("tekst_afdeling", "CAST(afd.[Afdelingstekst] AS NVARCHAR(1000))"),
    ("aktiv_fra_afdeling", "CAST(afd.[AktivFra] AS DATE)"),
    ("aktiv_til_afdeling", "CAST(afd.[AktivTil] AS DATE)"),
    ("omkostningsstednummer", "CAST(omk.[omkostningsstednummer] AS NVARCHAR(50))"),
    ("tekst_omkostningssted", "CAST(omk.[Omkostningsstedtekst] AS NVARCHAR(1000))"),
    ("aktiv_fra_omkostningssted", "CAST(omk.[AktivFra] AS DATE)"),
    ("aktiv_til_omkostningssted", "CAST(omk.[AktivTil] AS DATE)"),
    ("e1", "CAST(ef.[E1] AS NVARCHAR(4))"),
    ("tekst_e1", "CAST(ef.[E1Tekst] AS NVARCHAR(360))"),
    *((f"s{n}", f"CAST(sti.[nummer{n}] AS NVARCHAR(100))") for n in _NIVEAUER),
    *((f"tekst_s{n}", f"CAST(sti.[tekst{n}] AS NVARCHAR(1000))") for n in _NIVEAUER),
    ("omkostningssted_niveau", STI_NIVEAU_SQL),
    ("okosted_kode", okosted_kode_sql(STI_BLAD_NUMMER_SQL, STI_NIVEAU_SQL)),
    (
        "afdeling_afviger_fra_sti",
        "CAST(CASE"
        " WHEN afd.[Afdelingsnummer] IS NULL OR sti.[max_OmkostningsstedId] IS NULL THEN NULL"
        " WHEN afd.[Afdelingsnummer] IN ("
        + ", ".join(f"sti.[nummer{n}]" for n in _NIVEAUER)
        + ") THEN 0 ELSE 1 END AS BIT)",
    ),
]

# Columns dim.Kontoplan takes as they are; okosted_kode becomes dw_ek_Okosted there.
KONTOPLAN_STG_ATTRIBUTES: tuple[str, ...] = tuple(
    column for column, _ in _COLUMNS if column not in ("clean_code_Kontoplan", "okosted_kode")
)

# Current version per key; the last sort keys complete the archive's primary key.
_CTES = f"""
    {KONTO_STI_CTES},
    afdeling AS (
        SELECT * FROM (
            SELECT a.*, ROW_NUMBER() OVER (
                PARTITION BY a.[RECID]
                ORDER BY a.[EndDateTime] DESC, a.[StartDateTime] DESC, a.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_afdeling] a
        ) v WHERE v._rn = 1
    ),
    virksomhedsenhed AS (
        SELECT * FROM (
            SELECT ve.*, ROW_NUMBER() OVER (
                PARTITION BY ve.[RECID]
                ORDER BY ve.[EndDateTime] DESC, ve.[StartDateTime] DESC, ve.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_virksomhedsenhed] ve
        ) v WHERE v._rn = 1
    ),
    hovedkonto_kobling AS (
        SELECT * FROM (
            SELECT l.*, ROW_NUMBER() OVER (
                PARTITION BY l.[FinanskontoId]
                ORDER BY l.[EndDateTime] DESC, l.[StartDateTime] DESC, l.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_finanskonto_hovedkonto] l
        ) v WHERE v._rn = 1
    ),
    {_version_id_cte("hovedkonto_id", "sydax_hovedkonto", "HovedkontoId", "ref_RECID")},
    hovedkonto AS (
        SELECT * FROM (
            SELECT hk.*, ROW_NUMBER() OVER (
                PARTITION BY hk.[ref_RECID]
                ORDER BY hk.[EndDateTime] DESC, hk.[StartDateTime] DESC, hk.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_hovedkonto] hk
        ) v WHERE v._rn = 1
    ),
    gruppering_autoriseret_kobling AS (
        SELECT * FROM (
            SELECT l.*, hk_v.[ref_RECID] AS [hovedkonto_ref_RECID], ROW_NUMBER() OVER (
                PARTITION BY hk_v.[ref_RECID]
                ORDER BY l.[EndDateTime] DESC, l.[StartDateTime] DESC,
                         l.[FinanskontoGrupperingAutoriseretId] DESC, l.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_finanskonto_gruppering_autoriseret] l
            INNER JOIN hovedkonto_id hk_v
                ON hk_v.[Kildesystem] = l.[Kildesystem]
               AND hk_v.[HovedkontoId] = l.[HovedkontoId]
        ) v WHERE v._rn = 1
    ),
    {_version_id_cte(
        "gruppering_autoriseret_id", "sydax_gruppering_autoriseret", "G1Id", "ref_RECID"
    )},
    gruppering_autoriseret AS (
        SELECT * FROM (
            SELECT ga.*, ROW_NUMBER() OVER (
                PARTITION BY ga.[ref_RECID]
                ORDER BY ga.[EndDateTime] DESC, ga.[StartDateTime] DESC, ga.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_gruppering_autoriseret] ga
        ) v WHERE v._rn = 1
    ),
    gruppering AS (
        SELECT * FROM (
            SELECT g.*, ROW_NUMBER() OVER (
                PARTITION BY g.[RECID]
                ORDER BY g.[EndDateTime] DESC, g.[StartDateTime] DESC, g.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_gruppering] g
        ) v WHERE v._rn = 1
    ),
    art AS (
        SELECT * FROM (
            SELECT a.*, ROW_NUMBER() OVER (
                PARTITION BY a.[RECID]
                ORDER BY a.[EndDateTime] DESC, a.[StartDateTime] DESC, a.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_art] a
        ) v WHERE v._rn = 1
    ),
    funktion AS (
        SELECT * FROM (
            SELECT f.*, ROW_NUMBER() OVER (
                PARTITION BY f.[F1], {_blank_to_null("f.[F2]")}, {_blank_to_null("f.[F3]")}
                ORDER BY f.[Modified] DESC, f.[EndDateTime] DESC, f.[StartDateTime] DESC,
                         f.[Kildesystem], f.[ref_RECID]
            ) AS _rn
            FROM [arc].[sydax_funktion] f
        ) v WHERE v._rn = 1
    ),
    dranst AS (
        SELECT * FROM (
            SELECT d.*, ROW_NUMBER() OVER (
                PARTITION BY d.[D1]
                ORDER BY d.[EndDateTime] DESC, d.[StartDateTime] DESC,
                         d.[Kildesystem], d.[ref_RECID]
            ) AS _rn
            FROM [arc].[sydax_dranst] d
        ) v WHERE v._rn = 1
    ),
    ejerforhold_kobling AS (
        SELECT * FROM (
            SELECT l.*, ROW_NUMBER() OVER (
                PARTITION BY l.[FinanskontoId]
                ORDER BY l.[EndDateTime] DESC, l.[StartDateTime] DESC, l.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_finanskonto_ejerforhold] l
        ) v WHERE v._rn = 1
    ),
    {_version_id_cte("ejerforhold_id", "sydax_ejerforhold", "EjerforholdId", "E1")},
    ejerforhold AS (
        SELECT * FROM (
            SELECT e.*, ROW_NUMBER() OVER (
                PARTITION BY e.[E1]
                ORDER BY e.[EndDateTime] DESC, e.[StartDateTime] DESC, e.[Kildesystem]
            ) AS _rn
            FROM [arc].[sydax_ejerforhold] e
        ) v WHERE v._rn = 1
    )"""

# A level-1 or level-2 function has blank lower levels.
_FROM = f"""{KONTO_STI_FROM}
    LEFT JOIN afdeling afd
        ON afd.[RECID] = konto.[afd_RECID]
    LEFT JOIN virksomhedsenhed ve
        ON ve.[RECID] = konto.[ve_RECID]
    LEFT JOIN hovedkonto_kobling hk_link
        ON hk_link.[FinanskontoId] = konto.[FinanskontoId]
    LEFT JOIN hovedkonto_id hk_id
        ON hk_id.[Kildesystem] = hk_link.[Kildesystem]
       AND hk_id.[HovedkontoId] = hk_link.[Hovedkontoid]
    LEFT JOIN hovedkonto hk
        ON hk.[ref_RECID] = hk_id.[ref_RECID]
    LEFT JOIN gruppering_autoriseret_kobling ga_link
        ON ga_link.[hovedkonto_ref_RECID] = hk.[ref_RECID]
    LEFT JOIN gruppering_autoriseret_id ga_id
        ON ga_id.[Kildesystem] = ga_link.[Kildesystem]
       AND ga_id.[G1Id] = ga_link.[G1Id]
    LEFT JOIN gruppering_autoriseret ga
        ON ga.[ref_RECID] = ga_id.[ref_RECID]
    LEFT JOIN gruppering grp
        ON grp.[RECID] = konto.[grp_RECID]
    LEFT JOIN art
        ON art.[RECID] = konto.[art_RECID]
    LEFT JOIN funktion funk_f1
        ON funk_f1.[F1] = hk.[F1]
       AND {_blank_to_null("funk_f1.[F2]")} IS NULL
       AND {_blank_to_null("funk_f1.[F3]")} IS NULL
    LEFT JOIN funktion funk_f2
        ON funk_f2.[F1] = hk.[F1]
       AND funk_f2.[F2] = hk.[F2]
       AND {_blank_to_null("hk.[F2]")} IS NOT NULL
       AND {_blank_to_null("funk_f2.[F3]")} IS NULL
    LEFT JOIN funktion funk_f3
        ON funk_f3.[F1] = hk.[F1]
       AND funk_f3.[F2] = hk.[F2]
       AND funk_f3.[F3] = hk.[F3]
       AND {_blank_to_null("hk.[F3]")} IS NOT NULL
    LEFT JOIN dranst dr
        ON dr.[D1] = hk.[D1]
    LEFT JOIN ejerforhold_kobling ef_link
        ON ef_link.[FinanskontoId] = konto.[FinanskontoId]
    LEFT JOIN ejerforhold_id ef_id
        ON ef_id.[Kildesystem] = ef_link.[Kildesystem]
       AND ef_id.[EjerforholdId] = ef_link.[EjerforholdId]
    LEFT JOIN ejerforhold ef
        ON ef.[E1] = ef_id.[E1]"""

STG_SQL = (
    f";WITH {_CTES}\n    SELECT\n"
    + ",\n".join(f"        {expression} AS {column}" for column, expression in _COLUMNS)
    + f"\n    INTO [stg].[dim_Kontoplan_sydax]{_FROM};"
)

# Keys on the account or its links that find nothing in the archive they point at.
# The source can send anything, so these are logged, not raised.
_LOOKUP_MISSES: list[tuple[str, str]] = [
    ("os_recid_not_found", "konto.[os_RECID] IS NOT NULL AND omk.[RECID] IS NULL"),
    (
        "omkostningssted_without_path",
        "omk.[RECID] IS NOT NULL AND sti.[max_OmkostningsstedId] IS NULL",
    ),
    ("afd_recid_not_found", "konto.[afd_RECID] IS NOT NULL AND afd.[RECID] IS NULL"),
    ("ve_recid_not_found", "konto.[ve_RECID] IS NOT NULL AND ve.[RECID] IS NULL"),
    ("grp_recid_not_found", "konto.[grp_RECID] IS NOT NULL AND grp.[RECID] IS NULL"),
    ("art_recid_not_found", "konto.[art_RECID] IS NOT NULL AND art.[RECID] IS NULL"),
    (
        "hovedkonto_not_found",
        "hk_link.[FinanskontoId] IS NOT NULL AND hk.[ref_RECID] IS NULL",
    ),
    (
        "gruppering_autoriseret_not_found",
        "ga_link.[G1Id] IS NOT NULL AND ga.[ref_RECID] IS NULL",
    ),
    ("f1_without_funktion_text", "hk.[F1] IS NOT NULL AND funk_f1.[F1] IS NULL"),
    (
        "f2_without_funktion_text",
        f"{_blank_to_null('hk.[F2]')} IS NOT NULL AND funk_f2.[F1] IS NULL",
    ),
    (
        "f3_without_funktion_text",
        f"{_blank_to_null('hk.[F3]')} IS NOT NULL AND funk_f3.[F1] IS NULL",
    ),
    ("d1_not_found_in_dranst", "hk.[D1] IS NOT NULL AND dr.[D1] IS NULL"),
    (
        "ejerforhold_not_found",
        "ef_link.[FinanskontoId] IS NOT NULL AND ef.[E1] IS NULL",
    ),
]

LOOKUP_MISSES_SQL = (
    f";WITH {_CTES}\n    SELECT\n"
    + ",\n".join(
        f"        SUM(CASE WHEN {condition} THEN 1 ELSE 0 END) AS {name}"
        for name, condition in _LOOKUP_MISSES
    )
    + f"{_FROM};"
)


@asset(
    key=AssetKey(["erp", "stg_dim_Kontoplan_sydax"]),
    group_name="erp_staging",
    compute_kind="mssql",
    deps=[
        "arc_sydax_finanskonto",
        "arc_sydax_omkostningssted",
        "arc_sydax_omkostningssted_hierarki",
        "arc_sydax_afdeling",
        "arc_sydax_virksomhedsenhed",
        "arc_sydax_finanskonto_hovedkonto",
        "arc_sydax_hovedkonto",
        "arc_sydax_gruppering",
        "arc_sydax_finanskonto_gruppering_autoriseret",
        "arc_sydax_gruppering_autoriseret",
        "arc_sydax_art",
        "arc_sydax_funktion",
        "arc_sydax_dranst",
        "arc_sydax_finanskonto_ejerforhold",
        "arc_sydax_ejerforhold",
    ],
    tags={
        "domain": "erp",
        "layer": "dim",
        "source": "sydax",
        "entity": "kontoplan",
    },
    description=(
        "One row per SydAX FinanskontoId: the account's path s1-s20 through its own "
        "omkostningssted, its kontostreng, its hovedkonto through FinanskontoHovedkonto, "
        "and gruppering, art and ejerforhold, each from the current archive version."
    ),
)
def stg_dim_Kontoplan_sydax(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
) -> MaterializeResult:
    """Rebuild stg.dim_Kontoplan_sydax from the archives; log keys that find nothing."""

    with mssql_target_staging.get_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute("DROP TABLE IF EXISTS [stg].[dim_Kontoplan_sydax];")
            cursor.execute(STG_SQL)
            row_count = cursor.rowcount
            context.log.info(f"Created stg.dim_Kontoplan_sydax with {row_count} rows")

            cursor.execute(
                """
                CREATE UNIQUE CLUSTERED INDEX IX_dim_kontoplan_sydax_CleanCode
                ON [stg].[dim_Kontoplan_sydax](clean_code_Kontoplan);
                """
            )
            conn.commit()

            cursor.execute(LOOKUP_MISSES_SQL)
            misses = dict(zip((name for name, _ in _LOOKUP_MISSES), cursor.fetchone(), strict=True))
            for name, count in misses.items():
                if count:
                    context.log.warning(f"stg.dim_Kontoplan_sydax: {name} for {count} accounts")

            cursor.execute(
                """
                SELECT
                    COUNT(s1),
                    COUNT(hovedkontonummer),
                    COUNT(tekst_g1),
                    COUNT(virksomhedsenhed),
                    COUNT(e1)
                FROM [stg].[dim_Kontoplan_sydax]
                """
            )
            coverage = dict(
                zip(
                    ("has_s1", "has_hovedkonto", "has_tekst_g1", "has_virksomhedsenhed", "has_e1"),
                    cursor.fetchone(),
                    strict=True,
                )
            )
            context.log.info(f"Coverage of {row_count} rows: {coverage}")
        finally:
            cursor.close()

    return MaterializeResult(
        metadata={
            "table": "stg.dim_Kontoplan_sydax",
            "row_count": row_count,
            **coverage,
            **misses,
        }
    )
