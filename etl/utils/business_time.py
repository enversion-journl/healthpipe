# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The DWH's business time zone: Danish local time."""

from zoneinfo import ZoneInfo

# Danish "today", ages and offset-aware source values are resolved in this zone, never in the
# server or container clock. The T-SQL counterpart is `DW_TIMEZONE_SQL` in `utils/sql/business_time.py`.
DW_TIMEZONE = ZoneInfo("Europe/Copenhagen")
