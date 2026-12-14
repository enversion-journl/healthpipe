# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Dimension Update: Varemodtagelse

Transaction dimension for the ILS goods-receipt lines (dbo.ordvlev):
dw_ek_Varemodtagelse is the shared PK with fct.Varemodtagelse, resolved from
map.Varemodtagelse (same pattern as dim.Ordre/fct.Ordre). The text columns are
stored unmasked; the invoice number is partly free text.

Type 1 SCD — overwrite on change. The MERGE has no WHEN NOT MATCHED BY SOURCE
clause: in delta mode staging holds only the restaged receipts, so a delete would
remove every other receipt, and the archive does not detect deletes anyway.
"""

from core.dfm_config import RunModeConfig
from core.dfm_manager import DfmManager
from core.resources import MSSQLResource
from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

# Everything the MERGE writes apart from the key.
ATTRIBUTE_COLUMNS: tuple[str, ...] = (
    "clean_code_Varemodtagelse",
    "bk_prrowid",
    "lokation",
    "fakturanummer",
    "batchnummer",
    "lotnummer",
    "beholder",
    "modtageenhed",
    "udleveringsenhed",
    "sw_erstat",
    "wms_sendt",
    "delleverancenummer",
)

RESOLVE_SQL = """
    DROP TABLE IF EXISTS #Varemodtagelse_Resolved;

    SELECT
        m.dw_ek_Varemodtagelse,
        s.clean_code_Varemodtagelse,
        s.bk_prrowid,
        s.lokation,
        s.fakturanummer,
        s.batchnummer,
        s.lotnummer,
        s.beholder,
        s.modtageenhed,
        s.udleveringsenhed,
        s.sw_erstat,
        s.wms_sendt,
        s.delleverancenummer
    INTO #Varemodtagelse_Resolved
    FROM [stg].[dim_Varemodtagelse_ils] s
    INNER JOIN [map].[Varemodtagelse] m
        ON m.clean_code_Varemodtagelse = s.clean_code_Varemodtagelse;

    CREATE UNIQUE CLUSTERED INDEX IX_Varemodtagelse_Resolved_EK
    ON #Varemodtagelse_Resolved(dw_ek_Varemodtagelse);
"""

UNMAPPED_SQL = """
    SELECT COUNT(*)
    FROM [stg].[dim_Varemodtagelse_ils] s
    LEFT JOIN [map].[Varemodtagelse] m
        ON m.clean_code_Varemodtagelse = s.clean_code_Varemodtagelse
    WHERE m.dw_ek_Varemodtagelse IS NULL;
"""


def _merge_sql() -> str:
    src_cols = ", ".join(f"src.{c}" for c in ATTRIBUTE_COLUMNS)
    tgt_cols = ", ".join(f"tgt.{c}" for c in ATTRIBUTE_COLUMNS)
    update_set = "".join(f"        tgt.{c} = src.{c},\n" for c in ATTRIBUTE_COLUMNS)
    insert_cols = ", ".join(ATTRIBUTE_COLUMNS)

    return f"""
    MERGE INTO [dim].[Varemodtagelse] AS tgt
    USING #Varemodtagelse_Resolved AS src
        ON tgt.dw_ek_Varemodtagelse = src.dw_ek_Varemodtagelse
    WHEN MATCHED AND EXISTS (
        SELECT {src_cols}
        EXCEPT
        SELECT {tgt_cols}
    ) THEN UPDATE SET
{update_set}        tgt.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
    WHEN NOT MATCHED THEN INSERT (
        dw_ek_Varemodtagelse, {insert_cols},
        dw_timestamp_insert, dw_timestamp_update
    ) VALUES (
        src.dw_ek_Varemodtagelse, {src_cols},
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    );
"""


def _insert_sql() -> str:
    cols = ", ".join(ATTRIBUTE_COLUMNS)
    src_cols = ", ".join(f"src.{c}" for c in ATTRIBUTE_COLUMNS)
    return f"""
    INSERT INTO [dim].[Varemodtagelse] WITH (TABLOCK) (
        dw_ek_Varemodtagelse, {cols},
        dw_timestamp_insert, dw_timestamp_update
    )
    SELECT
        src.dw_ek_Varemodtagelse, {src_cols},
        {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC}
    FROM #Varemodtagelse_Resolved src;
"""


MERGE_SQL = _merge_sql()
INSERT_SQL = _insert_sql()


@asset(
    group_name="erp_dimension",
    compute_kind="mssql",
    deps=[
        AssetKey(["staging_infra_erp"]),
        AssetKey(["erp", "stg_dim_Varemodtagelse_ils"]),
        AssetKey(["map_Varemodtagelse"]),
    ],
    tags={
        "domain": "erp",
        "layer": "dimensions",
        "module": "datawarehouse",
        "scd": "type1",
    },
    description=(
        "MERGE dim.Varemodtagelse (Type 1 SCD) from stg.dim_Varemodtagelse_ils via "
        "map.Varemodtagelse"
    ),
)
def dim_Varemodtagelse(
    context: AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
    config: RunModeConfig,
) -> MaterializeResult:
    """Dimension maintenance: MERGE ILS goods-receipt attributes."""

    dfm = DfmManager(mssql_target_staging, context)
    run_ctx = dfm.start_dfm_run(
        "dim", "Varemodtagelse", dagster_run_id=context.run_id, mode=config.mode
    )

    rows_affected = 0
    total = 0

    try:
        with mssql_target_staging.get_connection() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(UNMAPPED_SQL)
                unmapped_rows = cursor.fetchone()[0]
                if unmapped_rows > 0:
                    raise ValueError(
                        f"dim_Varemodtagelse: {unmapped_rows} staging rows have no match in "
                        "map.Varemodtagelse. Ensure map_Varemodtagelse runs before "
                        "dim_Varemodtagelse."
                    )

                cursor.execute(RESOLVE_SQL)

                # On a fresh or rebuilt table (only the -1 sentinel) a bulk INSERT
                # WITH (TABLOCK) can be minimally logged; MERGE is always fully
                # logged. map.Varemodtagelse's IDENTITY starts at 1, so it never hits -1.
                cursor.execute(
                    "SELECT CASE WHEN EXISTS (SELECT 1 FROM [dim].[Varemodtagelse] "
                    "WHERE dw_ek_Varemodtagelse <> -1) THEN 1 ELSE 0 END"
                )
                if cursor.fetchone()[0]:
                    cursor.execute(MERGE_SQL)
                else:
                    context.log.info("Target holds only the -1 sentinel - bulk INSERT")
                    cursor.execute(INSERT_SQL)
                rows_affected = cursor.rowcount
                conn.commit()

                cursor.execute("DROP TABLE IF EXISTS #Varemodtagelse_Resolved;")
                cursor.execute("UPDATE STATISTICS [dim].[Varemodtagelse];")
                # UPDATE STATISTICS is transactional and the connection is not
                # autocommit, so without this commit it is rolled back on close.
                conn.commit()

                cursor.execute(
                    "SELECT COUNT(*) FROM [dim].[Varemodtagelse] WHERE dw_ek_Varemodtagelse <> -1"
                )
                total = cursor.fetchone()[0] or 0
            finally:
                cursor.close()

        context.log.info(f"dim.Varemodtagelse: {rows_affected} merged, {total} total")

        logged_checkpoint = None
        if config.should_advance_checkpoint:
            dfm.set_checkpoint("dim", "Varemodtagelse", mode=config.mode)
            logged_checkpoint = dfm.get_checkpoint("dim", "Varemodtagelse")
        dfm.complete_dfm_run(
            run_ctx.log_id, checkpoint_after=logged_checkpoint, rows_affected=rows_affected
        )
    except Exception as exc:
        dfm.fail_dfm_run(run_ctx.log_id, error_message=str(exc))
        raise

    return MaterializeResult(
        metadata={
            "table": "dim.Varemodtagelse",
            "rows_affected": rows_affected,
            "total_rows": total,
            "source_tables": "stg.dim_Varemodtagelse_ils + map.Varemodtagelse",
            "pattern": "MERGE (Type 1 SCD)",
            "mode": config.mode,
        }
    )
