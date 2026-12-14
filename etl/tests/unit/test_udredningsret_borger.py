# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for udredningsrets Patient-stubs (DSA/FHIR/Patient/Patient_Udredningsret.py).

To-pas-designet er arvet fra HAIBA/DRG (spec §5): CPR_SQL'ens kilde
og filtre, registreringen i DSA.FHIR.Patient og placeringen i
udredningsret_ingest_job. Selve skrivningen går gennem Patient-indgangen og
testes sammen med de øvrige kilder i test_cpr_stub_asset.py.
"""

import pytest
from DSA.FHIR.Patient.Patient_Udredningsret import (
    CPR_SQL,
)

pytestmark = pytest.mark.unit

ARC = "[arc].[udredningsret_mont]"


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# CPR_SQL
# ---------------------------------------------------------------------------


def test_cpr_sql_laeser_kun_levende_arkivraekker_fra_mont():
    """Kilden er arc.udredningsret_mont (aldrig ext), og en markoer der har
    forladt snapshottet maa ikke skabe en person."""
    assert ARC in CPR_SQL
    assert "[ext]." not in CPR_SQL
    assert "[dw_is_deleted] = 0" in CPR_SQL
    assert "[CPR] IS NOT NULL" in CPR_SQL
    assert "LTRIM(RTRIM([CPR])) <> ''" in CPR_SQL
    assert "DISTINCT" in CPR_SQL  # set-baseret: ~8M raekker, <1M personer


def test_cpr_sql_laengdecaster_aldrig_cpr():
    """CAST(cpr AS NVARCHAR(10)) ville stille trunkere en defekt 11+-tegns
    vaerdi og oprette en stub under en anden persons identitet. Samme
    beslutning som DRG: en for lang vaerdi matcher bare ikke."""
    uden_kommentarer = "\n".join(
        linje for linje in CPR_SQL.splitlines() if not linje.strip().startswith("--")
    )
    assert "CAST(" not in uden_kommentarer
    assert "NVARCHAR" not in uden_kommentarer
    assert "LTRIM(RTRIM([CPR])) AS cpr" in CPR_SQL


# ---------------------------------------------------------------------------
# Registrering og job-placering
# ---------------------------------------------------------------------------


def test_ingest_job_oploeser_stub_assettet_i_asset_grafen():
    """AssetSelection.groups() oploeser en ukendt gruppe til tom selektion uden
    fejl — derfor tjekkes mod den rigtige graf, ikke kun mod strengen."""
    from definitions import defs
    from jobs.udredningsret_jobs import udredningsret_ingest_job

    graph = defs.resolve_asset_graph()
    valgt = {k.to_user_string() for k in udredningsret_ingest_job.selection.resolve(graph)}

    assert "fhir_patient_udredningsret" in valgt
    assert "arc_udredningsret_mont" in valgt
    assert "ext_udredningsret" in valgt
