# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Shared SQL fragments for supplier tax-id normalisation (clean_code_Kreditor).

Every chain that builds or looks up a clean_code_Kreditor uses
``sql_cvr_cleancode_from_column``, whatever the source column (SydAX JuridiskEnhed,
ILS se_nr/cvr_nr/lnr, MySupply LeverandorCVR/FakturaUdstederCVRNummer, KMD
SupplierCompanyTaxID), so the same tax id gives the same map.Kreditor key in every
system.

MySupply header.faktura_udsteder_cvr_nummer_type is observational metadata only — values
seen in production include: (null), CPR, cvr, DK:CPR, DK:cvr, DK:VAT, ean, n/a, SE,
SEN, Telefon, VAT, ZZZ. Historically, DK:VAT on the type field often indicated that
the header number was a momsnummer (VAT id); newer data tends to store moms in
metadata.leverandoer_cvr with type cvr/DK:cvr on the header instead. We do not branch
on type labels — both value columns are normalised on pre_stg / apply-pass
so legacy and current layouts both match KMD without reclassifying rows by era.

Tax-id columns may hold cvr, Danish momsnummer (VAT), or foreign ids, written with
spaces or hyphens ("DK 32 89 34 22", "DK-28344910", "556343-482701"). Observed country
prefixes on the value itself include DK, SE, and DE (two letters + digits). We remove
spaces and hyphens, then strip any [A-Z]{2} prefix when the next character is a digit,
so DK30049179, SE1234567890 and DE123456789 all normalise consistently.
"""


def _sql_packed_tax_id(column: str) -> str:
    """Return SQL expression: the tax id without spaces and hyphens."""
    return f"REPLACE(REPLACE(CAST({column} AS NVARCHAR(255)), ' ', ''), '-', '')"


def sql_cvr_cleancode_from_column(column: str) -> str:
    """Return SQL CASE: NULL when empty, else CVR_{normalised tax id}."""
    packed = _sql_packed_tax_id(column)
    return f"""CASE
            WHEN NULLIF({packed}, '') IS NOT NULL
            THEN 'CVR_' + CASE WHEN {packed} LIKE '[A-Z][A-Z][0-9]%'
                               THEN SUBSTRING({packed}, 3, LEN({packed}))
                               ELSE {packed} END
            ELSE NULL
        END"""


# ILS giro = 'Person' suppliers (home patients, employees with expenses) carry a
# birth date or CPR number in se_nr/cvr_nr, not a CVR. Every ILS chain that
# derives a clean_code_Kreditor must go through this guard so a person never
# becomes, or links to, a CVR-keyed map.Kreditor member. giro is matched
# verbatim, like the datamarts' Person masking.


def sql_unless_ils_person(candidate: str, giro: str = "lev.giro") -> str:
    """NULL for ILS giro = 'Person' rows, else the candidate expression."""
    return f"CASE WHEN {giro} = 'Person' THEN NULL ELSE {candidate} END"


def sql_ils_kreditor_cleancode(se_nr: str = "lev.se_nr", giro: str = "lev.giro") -> str:
    """ILS clean_code_Kreditor from lev.se_nr; NULL for giro = 'Person' rows."""
    return sql_unless_ils_person(sql_cvr_cleancode_from_column(se_nr), giro)
