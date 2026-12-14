# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for the UUIDv7 FHIR resource id helper."""

from unittest.mock import patch

import pytest
from utils.fhir.resource_ids import new_resource_id

pytestmark = pytest.mark.unit


def test_new_resource_id_matches_rfc_9562_example():
    # RFC 9562 A.6 at 2022-02-22 19:22:22 UTC; the random bytes set every version and variant bit.
    with (
        patch("utils.fhir.resource_ids.time.time_ns", return_value=1_645_557_742_000_000_000),
        patch(
            "utils.fhir.resource_ids.os.urandom",
            return_value=bytes.fromhex("fcc3d8c4dc0c0c07398f"),
        ),
    ):
        assert new_resource_id() == "017f22e2-79b0-7cc3-98c4-dc0c0c07398f"


def test_new_resource_ids_sort_as_strings_in_creation_order():
    start_ms = 1_795_564_800_000
    offsets_ms = [0, 1, 255, 256, 65_535, 65_536, 86_400_000]
    with patch(
        "utils.fhir.resource_ids.time.time_ns",
        side_effect=[(start_ms + offset) * 1_000_000 for offset in offsets_ms],
    ):
        ids = [new_resource_id() for _ in offsets_ms]
    assert sorted(ids) == ids
