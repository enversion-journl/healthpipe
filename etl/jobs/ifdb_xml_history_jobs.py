# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Jobs for the unpacked IFDB XML: the history unpack and the read-source switch.

The delta unpack assets start at the FHIR readers' checkpoint on their first run;
the parents before that point are unpacked by the history assets in group
``ifdb_xml_history``, a bounded part per run. No daily job selects that group.
"""

import dagster as dg

ifdb_xml_history_job = dg.define_asset_job(
    name="ifdb_xml_history_job",
    selection=dg.AssetSelection.groups("ifdb_xml_history"),
    # One asset at a time: each parses in its own process pool.
    executor_def=dg.multiprocess_executor.configured({"max_concurrent": 1}),
    description=(
        "Unpack the next part of the aktivitetsresultat and RIS-ydelse XML history "
        "(parents before the delta unpack's first checkpoint), about max_parents per "
        "asset and run (the run finishes the slice in progress). Resumes at its own "
        "DFM checkpoint; reports complete when the history end is reached."
    ),
    tags={"domain": "ifdb", "layer": "archive", "source": "ifdb"},
)

ifdb_xml_read_source_job = dg.define_asset_job(
    name="ifdb_xml_read_source_job",
    selection=dg.AssetSelection.assets("ifdb_xml_read_source"),
    description="Switch the FHIR builders between parsing IFDB XML and reading the archive.",
)
