# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Unit tests for infrastructure/security/verify_sor_expansion.py (DB-free)."""

from __future__ import annotations

import pytest
from infrastructure.security.verify_sor_expansion import (
    _iter_candidate_codes,
)

pytestmark = pytest.mark.unit


def test_iter_candidate_codes_respects_max_subtree_and_requires_children():
    children = {"1": ["2", "3"], "2": ["4"]}
    assert list(_iter_candidate_codes(["1"], children, 3)) == [("2", "4")]


def test_iter_candidate_codes_yields_nothing_for_leaf_grants():
    assert list(_iter_candidate_codes(["9"], {"1": ["2"]}, 100)) == []


def test_iter_candidate_codes_dedups_across_overlapping_grants():
    children = {"1": ["2"], "2": ["3"]}
    cands = list(_iter_candidate_codes(["1", "2"], children, 10))
    assert cands.count(("2", "3")) == 1
