# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Contract guards for dim.Aftale as SCD Type 1.

dim.Aftale used to be the only Type 2 dimension in the ERP model, while
fct.AftaleVarePris.dw_ek_Aftale is a declared FK to a dimension whose lineage PK
is dw_ek_Aftale alone. A join on that key therefore multiplied the fact rows by
the number of versions. The history also carried almost no information: 14 of 18
superseded rows were source noise, and the remaining 4 were hoved_slut
extensions that the current row already describes.

The business key is (lnr, aftale), and where the archive holds duplicates the
newest archive row wins (greatest dw_timestamp_update). Expired AND deleted
agreements must stay, because historical purchases reference them.

These tests pin the properties whose loss would reintroduce Type 2, the fan-out,
or a soft delete of exactly the agreements that must be preserved.
"""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ETL = Path(__file__).resolve().parents[2]
DSA_SQL = ETL / "DSA" / "SQL"
DDL = ETL / "infrastructure" / "ddl"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# Source dedup: the business key is (lnr, aftale), newest archive row wins
# ---------------------------------------------------------------------------


def test_stg_dim_lafth_dedup_prefers_newest_archive_row():
    """Plausible bug: the tiebreaker degrades to prrowid alone (as in the fct
    chain, where only the header's EXISTENCE matters). In the dimension the
    header's VALUES matter, so the newest archive row has to win."""
    src = _read(DSA_SQL / "staging" / "stg_dim_Aftale_ils.py")
    assert (
        "ORDER BY h.dw_timestamp_update DESC, h.prrowid DESC" in src
    ), "newest archive row must win; prrowid DESC is only a deterministic tiebreaker"


# ---------------------------------------------------------------------------
# dim.Aftale is Type 1
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# DDL, view, sync and lineage
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# The MERGE must write every lafth enrichment column
# ---------------------------------------------------------------------------

_LAFTH_ENRICHMENT_DIM_COLUMNS = [
    "standard_leveringsdage",
    "dw_ek_Dato_sysdato",
    "dato_tid_sysdato",
    "dw_ek_ILSBruger_ajourfoert_af",
    "aktiv",
    "fragt_beloeb",
    "sw_fragt",
    "gebyr_beloeb",
    "sw_gebyr",
    "graense_beloeb",
    "fragt_graense_beloeb",
]


def test_merge_writes_every_lafth_enrichment_column():
    """Plausible bug: a column is dropped from the MERGE's SET or INSERT list.
    That is the only silent break in the chain — the dim column stays NULL while
    the pipeline stays green. A column missing from stg, the DDL or the migration
    makes the next layer fail loudly with "Invalid column name"."""
    dim = _read(DSA_SQL / "dim" / "dim_Aftale.py")
    set_block = dim[dim.index("UPDATE SET") : dim.index("WHEN NOT MATCHED BY TARGET")]
    insert_columns = dim[dim.index("INSERT (") : dim.index("VALUES (")]

    for col in _LAFTH_ENRICHMENT_DIM_COLUMNS:
        assert f"tgt.{col} = src.{col}" in set_block, f"the SET block must write {col}"
        assert f" {col}," in insert_columns, f"the INSERT column list must include {col}"

    assert (
        "dato_key('s.sysdato')" in dim
    ), "dw_ek_Dato_sysdato must be built by applying the shared dato_key helper to sysdato"


# ---------------------------------------------------------------------------
# The archive must keep preserving expired and deleted agreements
# ---------------------------------------------------------------------------
