# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""An account's path in SydAX' cost-centre hierarchy.

A path is a row of arc.sydax_omkostningssted_hierarki: nummer1-nummer20 from the
root down to the leaf, whose id is max_OmkostningsstedId. An account's path is the
one whose leaf is the current version of the account's own omkostningssted
(Finanskonto.os_RECID = Omkostningssted.RECID). An account without an
omkostningssted, or whose omkostningssted is no leaf in the hierarchy, has no path;
the account's afdeling is not used instead. Of several rows for one leaf, a path
the source still delivers (dw_is_deleted = 0) wins, as in the fact stagings.

Use ``KONTO_STI_CTES`` in a WITH clause and ``KONTO_STI_FROM`` as the FROM clause;
they give one row per FinanskontoId with the aliases konto, omk and sti.
"""

from DSA.CodeSystem.okosted.okosted import MAX_LEVELS

_NIVEAUER = range(1, MAX_LEVELS + 1)

# The last sort keys complete each archive's primary key.
KONTO_STI_CTES = """
    konto AS (
        SELECT *
        FROM (
            SELECT f.*,
                   ROW_NUMBER() OVER (
                       PARTITION BY f.[FinanskontoId]
                       ORDER BY f.[EndDateTime] DESC, f.[StartDateTime] DESC, f.[Kildesystem]
                   ) AS _rn
            FROM [arc].[sydax_finanskonto] f
            WHERE f.[FinanskontoId] IS NOT NULL
        ) v
        WHERE v._rn = 1
    ),
    omkostningssted AS (
        SELECT *
        FROM (
            SELECT o.*,
                   ROW_NUMBER() OVER (
                       PARTITION BY o.[RECID]
                       ORDER BY o.[EndDateTime] DESC, o.[StartDateTime] DESC,
                                o.[OmkostningsstedId] DESC, o.[Kildesystem]
                   ) AS _rn
            FROM [arc].[sydax_omkostningssted] o
        ) v
        WHERE v._rn = 1
    ),
    sti AS (
        SELECT *
        FROM (
            SELECT h.*,
                   ROW_NUMBER() OVER (
                       PARTITION BY h.[max_OmkostningsstedId]
                       ORDER BY h.[dw_is_deleted], COALESCE(h.[Slettet], 0),
                                h.[EndDateTime] DESC, h.[StartDateTime] DESC,
                                h.[dw_timestamp_update] DESC, h.[Kildesystem], h.[blad_noegle]
                   ) AS _rn
            FROM [arc].[sydax_omkostningssted_hierarki] h
            WHERE h.[max_OmkostningsstedId] IS NOT NULL
        ) v
        WHERE v._rn = 1
    )"""

KONTO_STI_FROM = """
    FROM konto
    LEFT JOIN omkostningssted omk
        ON omk.[RECID] = konto.[os_RECID]
    LEFT JOIN sti
        ON sti.[max_OmkostningsstedId] = omk.[OmkostningsstedId]"""


def _nummer(niveau: int) -> str:
    return f"NULLIF(LTRIM(RTRIM(sti.[nummer{niveau}])), '')"


# The path's deepest filled level and its nummer, the leaf's node in dim.Okosted.
STI_NIVEAU_SQL = (
    "CASE "
    + " ".join(f"WHEN {_nummer(n)} IS NOT NULL THEN {n}" for n in reversed(_NIVEAUER))
    + " ELSE NULL END"
)
STI_BLAD_NUMMER_SQL = "COALESCE(" + ", ".join(_nummer(n) for n in reversed(_NIVEAUER)) + ")"
