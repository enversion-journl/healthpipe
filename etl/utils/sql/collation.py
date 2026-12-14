# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Binary collations for exact key comparison and LIKE patterns."""

# Byte-for-byte comparison. A target computed key column holding such a key (e.g.
# fhir.Questionnaire_item.link_id_exact) is declared in the same collation.
EXACT_MATCH_COLLATION = "Latin1_General_BIN2"

# Keeps a LIKE range such as [A-Z] or [0-9] to its ASCII characters whatever the
# database collation.
PATTERN_COLLATION = "Latin1_General_100_BIN2"
