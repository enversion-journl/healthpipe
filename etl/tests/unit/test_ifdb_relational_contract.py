# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Et ConsumerView i lineage skal findes som vw_fhir-view."""

import re
from pathlib import Path

import pytest

ETL = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.unit


def test_lineage_consumerview_peger_paa_et_vw_fhir_view():
    """Et ConsumerView i lineage skal findes som vw_fhir-view.

    ConsumerView angiver aftagerviewet, naar det hedder noget andet end tabellen
    (fhir.SFI_datapoint_store laeses gennem vw_fhir.SFI_datapoint). Peger det paa et
    view, der ikke findes, lover lineage noget, aftageren ikke kan naa. En tabel uden
    ConsumerView behoever intet view.
    """
    vw = (ETL / "infrastructure/ddl/views/fhir/01_vw_fhir.sql").read_text(encoding="utf-8")
    views = {n.lower() for n in re.findall(r"CREATE OR ALTER VIEW \[vw_fhir\]\.\[(\w+)\]", vw)}
    erklaerede = set()
    for sti in sorted((ETL / "data_lineage/fhir").glob("*.yml")):
        tekst = sti.read_text(encoding="utf-8")
        view = re.search(r"^\s*ConsumerView:\s*vw_fhir\.(\w+)", tekst, re.M)
        if view:
            erklaerede.add(view.group(1))
    assert (
        views and erklaerede
    ), "ingen vw_fhir-views eller ConsumerViews fundet — testen rammer forbi"
    ukendte = sorted(v for v in erklaerede if v.lower() not in views)
    assert not ukendte, f"lineage peger paa ConsumerViews, der ikke findes: {ukendte}"
