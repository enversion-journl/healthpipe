# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The map.Okosted code of a cost centre's node, as cs_okosted mints it."""

from DSA.CodeSystem.okosted.okosted import LEVEL_SUFFIX, MAX_CODE_LENGTH


def okosted_kode_sql(nummer: str, niveau: str) -> str:
    """``<nummer>_NIVEAU_<niveau>`` for a non-NULL ``nummer``, else NULL."""
    return f"""CAST(CASE
                        WHEN {nummer} IS NOT NULL
                        THEN CONCAT(LTRIM(RTRIM({nummer})), '{LEVEL_SUFFIX}', {niveau})
                    END AS NVARCHAR({MAX_CODE_LENGTH}))"""
