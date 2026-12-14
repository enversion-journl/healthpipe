# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""The fct and dm tables that get dw_sk_Borger and populationsansvar, and their writers."""

from DSA.SQL.borger_keys.engine import BorgerKeysConfig
from DSA.SQL.staging.udredningsret_kolonner import FCT_FORLOEB_DWH_TABLE, FCT_MARKOER_DWH_TABLE


def _config(qualified_table: str, writer_asset: str) -> BorgerKeysConfig:
    schema, table = qualified_table.strip("[]").split("].[")
    return BorgerKeysConfig(schema=schema, table=table, writer_asset=writer_asset)


BORGER_KEYS_CONFIG: dict[str, BorgerKeysConfig] = {
    "drgkontakt": BorgerKeysConfig(schema="fct", table="DRGKontakt", writer_asset="fct_DRGKontakt"),
    "udredningsforloeb": _config(FCT_FORLOEB_DWH_TABLE, "fct_Udredningsforloeb"),
    "udredningsretmarkoer": _config(FCT_MARKOER_DWH_TABLE, "fct_UdredningsretMarkoer"),
}


def borger_keys_deps(writer_asset: str) -> list[str]:
    """The borger-key asset of the table ``writer_asset`` writes, for the table's DSO sync."""
    return [c.asset_name for c in BORGER_KEYS_CONFIG.values() if c.writer_asset == writer_asset]
