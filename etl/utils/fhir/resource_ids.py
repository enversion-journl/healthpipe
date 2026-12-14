# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Ids for new FHIR resources."""

import os
import time
import uuid

# A UUIDv7 is a 128-bit number; RFC 9562 fixes these fields, counted from the most significant bit:
#   bits 127-80  Unix time in milliseconds (48 bits), so ids sort by creation time
#   bits  79-76  version, always 7
#   bits  75-64  random (12 bits)
#   bits  63-62  variant, always binary 10
#   bits  61-0   random (62 bits)
# In the text form 017f22e2-79b0-7cc3-98c4-dc0c0c07398f the first 12 hex digits are the time,
# the 7 that opens the third group is the version, and the 8, 9, a or b that opens the fourth
# group carries the variant. Each mask has ones only on the bits of its field.
_VERSION_MASK = 0xF << 76
_VARIANT_MASK = 0x3 << 62


def new_resource_id() -> str:
    """Return an RFC 9562 UUIDv7 string; an id from a later millisecond sorts after earlier ones."""
    unix_ms = time.time_ns() // 1_000_000
    value = ((unix_ms & 0xFFFF_FFFF_FFFF) << 80) | int.from_bytes(os.urandom(10), "big")
    # Clear the field with the mask, then write the fixed value into the random bits it covered.
    value = (value & ~_VERSION_MASK) | (0x7 << 76)
    value = (value & ~_VARIANT_MASK) | (0x2 << 62)
    return str(uuid.UUID(int=value))
