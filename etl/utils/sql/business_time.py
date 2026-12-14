# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Danish business time in T-SQL: today's date and the current local time."""

# The Windows name for Danish time. The server clock (GETDATE, SYSDATETIME) follows the SQL
# Server host's zone, so "today" is stated explicitly instead.
DW_TIMEZONE_SQL = "Romance Standard Time"

TODAY_DK_SQL = f"CAST(SYSDATETIMEOFFSET() AT TIME ZONE '{DW_TIMEZONE_SQL}' AS date)"
