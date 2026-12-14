# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""MERGE that applies a resolved Type 1 snapshot to its dimension.

The source holds the dimension key and every attribute the MERGE writes. A row
whose attributes differ is updated, a new key is inserted, and a row no longer in
the source keeps its key; with a ``retire_column`` it also gets
``retire_column = retired_value`` plus any ``retired_assignments``. The -1 row is
never touched. dw_timestamp_update moves only on a real change.
"""

from collections.abc import Collection, Mapping, Sequence

from utils.sql.collation import EXACT_MATCH_COLLATION
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC


def build_type1_merge_sql(
    *,
    target: str,
    source: str,
    key_column: str,
    attribute_columns: Sequence[str],
    exact_compare_columns: Collection[str],
    retire_column: str | None = None,
    retired_value: int | None = None,
    retired_assignments: Mapping[str, str] | None = None,
    output_action_into: str | None = None,
) -> str:
    """The MERGE; ``exact_compare_columns`` compare byte for byte, so a case-only edit counts."""
    if (retire_column is None) != (retired_value is None):
        raise ValueError("retire_column and retired_value are set together or not at all")

    def compared(alias: str, column: str) -> str:
        if column in exact_compare_columns:
            return f"{alias}.{column} COLLATE {EXACT_MATCH_COLLATION}"
        return f"{alias}.{column}"

    src_cols = ", ".join(f"src.{c}" for c in attribute_columns)
    src_compared = ", ".join(compared("src", c) for c in attribute_columns)
    tgt_compared = ", ".join(compared("tgt", c) for c in attribute_columns)
    update_set = "".join(f"        tgt.{c} = src.{c},\n" for c in attribute_columns)
    retired_set = "".join(
        f"        tgt.{c} = {value},\n" for c, value in (retired_assignments or {}).items()
    )
    insert_cols = ", ".join(attribute_columns)
    output = (
        f"\n    OUTPUT $action INTO {output_action_into} (merge_action)"
        if output_action_into
        else ""
    )
    retire = (
        f"""
    WHEN NOT MATCHED BY SOURCE
        AND tgt.{key_column} <> -1
        AND (tgt.{retire_column} IS NULL OR tgt.{retire_column} <> {retired_value})
    THEN UPDATE SET
        tgt.{retire_column} = {retired_value},
{retired_set}        tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}"""
        if retire_column
        else ""
    )

    return f"""
    MERGE INTO {target} AS tgt
    USING {source} AS src
        ON tgt.{key_column} = src.{key_column}
    WHEN MATCHED AND EXISTS (
        SELECT {src_compared}
        EXCEPT
        SELECT {tgt_compared}
    ) THEN UPDATE SET
{update_set}        tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
    WHEN NOT MATCHED BY TARGET THEN INSERT (
        {key_column}, {insert_cols},
        dw_timestamp_insert, dw_timestamp_update
    ) VALUES (
        src.{key_column}, {src_cols},
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    ){retire}{output};
"""
