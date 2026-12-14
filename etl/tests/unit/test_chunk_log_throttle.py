# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Per-chunk log throttle: first chunk, periodic heartbeat, or slow chunk."""

import pytest
from DSI.connectors.mssql.extractor import _should_log_chunk


@pytest.mark.unit
@pytest.mark.parametrize(
    ("chunk", "fetch_seconds", "insert_seconds", "interval", "expected"),
    [
        (1, 0.1, 0.1, 100, True),
        (100, 0.1, 0.1, 100, True),
        (50, 0.1, 0.1, 100, False),
        (50, 6.0, 0.1, 100, True),
        (50, 0.1, 7.0, 100, True),
        (1242, 2.2, 0.5, 100, False),
        (7, 0.1, 0.1, 1, True),
    ],
)
def test_logs_first_periodic_and_slow_chunks(
    chunk, fetch_seconds, insert_seconds, interval, expected
):
    assert (
        _should_log_chunk(chunk, fetch_seconds, insert_seconds, interval=interval, slow_seconds=5.0)
        is expected
    )
