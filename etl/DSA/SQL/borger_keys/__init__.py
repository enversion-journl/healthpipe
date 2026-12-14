# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""dw_sk_Borger and populationsansvar on the fct and dm tables in BORGER_KEYS_CONFIG.

One asset per table in ``BORGER_KEYS_CONFIG``, after the asset that writes the table and
before its DSO sync. See docs/architecture/dwh_borger_keys.md.
"""

from DSA.SQL.borger_keys.config import BORGER_KEYS_CONFIG
from DSA.SQL.borger_keys.factory import create_borger_keys_asset

borger_keys_assets = [create_borger_keys_asset(cfg) for cfg in BORGER_KEYS_CONFIG.values()]

__all__ = ["borger_keys_assets"]
