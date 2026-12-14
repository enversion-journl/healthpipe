# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Dimension table asset for Organisation (SOR only).

Populates dim.Organisation with Type 1 SCD, sourced from fhir.Organization
(attributes) + ref.Organisation (the INT surrogate dw_ek_Organisation and the
fhir.Organization resource id behind it, carried as fhir_Organization_id).

dw_ek_Organisation comes from ref.Organisation; the self-referencing parent
(dw_ek_Organisation_parent) is resolved by joining fhir.Organization.part_of_id
back to ref.Organisation. Pass 2 unfolds that parent chain into kode_niveau /
navn_niveau columns (niveau1 = root).

Type 1: attributes, parent, dw_is_deleted, and hierarchy columns are overwritten
on change. Rows are never physically deleted — an org that leaves SOR keeps its
dim row so historical fact FKs still resolve. dw_is_deleted mirrors
ref.Organisation. The "Unknown" sentinel (-1) is seeded by the DDL.
"""

import dagster as dg
from core.resources import MSSQLResource
from DSA.SQL.common.hierarchy_unfold import HierarchyColumns, unfold_hierarchy
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC

ORGANISATION_HIERARCHY = HierarchyColumns(
    table="[dim].[Organisation]",
    key_column="dw_ek_Organisation",
    parent_column="dw_ek_Organisation_parent",
    code_column="kode",
    name_column="navn",
    depth=9,
    level_column="hierarki_niveau",
)


@dg.asset(
    name="dim_Organisation",
    deps=["staging_infra_organisation", "ref_organisation"],
    group_name="dwh_organisation",
    compute_kind="mssql",
    description=(
        "Populate dim.Organisation (Type 1 SCD, SOR only) from fhir.Organization "
        "+ ref.Organisation, then unfold the parent hierarchy"
    ),
)
def dim_Organisation(
    context: dg.AssetExecutionContext,
    mssql_target_staging: MSSQLResource,
) -> dg.MaterializeResult:
    """Populate dim.Organisation (Type 1 SCD) from fhir.Organization + ref.Organisation."""

    with mssql_target_staging.get_connection() as conn:
        cursor = conn.cursor()
        try:
            context.log.info(
                "Merging dim.Organisation from fhir.Organization + ref.Organisation..."
            )

            cursor.execute(
                f"""
                UPDATE d
                SET d.dw_is_deleted = r.dw_is_deleted,
                    d.dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
                FROM [dim].[Organisation] d
                JOIN [ref].[Organisation] r
                    ON r.dw_ek_Organisation = d.dw_ek_Organisation
                WHERE d.dw_is_deleted <> r.dw_is_deleted;
            """
            )
            flags_synced = cursor.rowcount

            cursor.execute(
                f"""
                MERGE INTO [dim].[Organisation] AS target
                USING (
                    SELECT
                        r.dw_ek_Organisation,
                        r.organization_id                           AS fhir_Organization_id,
                        r.sor_code                                  AS kode,
                        r.dw_is_deleted,
                        COALESCE(rp.dw_ek_Organisation, -1)         AS dw_ek_Organisation_parent,
                        rp.sor_code                                 AS kode_parent,
                        f.name                                      AS navn,
                        CASE WHEN LOWER(f.active) = 'true' THEN 1 ELSE 0 END AS aktiv
                    FROM [ref].[Organisation] r
                    JOIN [fhir].[Organization] f
                        ON f.organization_id = r.organization_id
                    LEFT JOIN [ref].[Organisation] rp
                        ON rp.organization_id = f.part_of_id
                ) AS source
                ON target.dw_ek_Organisation = source.dw_ek_Organisation
                WHEN MATCHED AND (
                       ISNULL(target.kode, '') <> ISNULL(source.kode, '')
                    OR target.dw_is_deleted <> source.dw_is_deleted
                    OR ISNULL(target.dw_ek_Organisation_parent, -1)
                        <> ISNULL(source.dw_ek_Organisation_parent, -1)
                    OR ISNULL(target.kode_parent, '') <> ISNULL(source.kode_parent, '')
                    OR ISNULL(target.fhir_Organization_id, N'')
                        <> ISNULL(source.fhir_Organization_id, N'')
                    OR ISNULL(target.navn, N'') <> ISNULL(source.navn, N'')
                    OR ISNULL(target.aktiv, 0) <> ISNULL(source.aktiv, 0)
                ) THEN
                    UPDATE SET
                        kode = source.kode,
                        dw_is_deleted = source.dw_is_deleted,
                        dw_ek_Organisation_parent = source.dw_ek_Organisation_parent,
                        kode_parent = source.kode_parent,
                        fhir_Organization_id = source.fhir_Organization_id,
                        navn = source.navn,
                        aktiv = source.aktiv,
                        dw_timestamp_update = {WRITE_TIMESTAMP_UTC}
                WHEN NOT MATCHED THEN
                    INSERT (dw_ek_Organisation, kode, dw_is_deleted,
                            dw_ek_Organisation_parent, kode_parent,
                            fhir_Organization_id, navn, aktiv,
                            dw_timestamp_insert, dw_timestamp_update)
                    VALUES (source.dw_ek_Organisation, source.kode, source.dw_is_deleted,
                            source.dw_ek_Organisation_parent, source.kode_parent,
                            source.fhir_Organization_id, source.navn, source.aktiv,
                            {WRITE_TIMESTAMP_UTC}, {WRITE_TIMESTAMP_UTC})
                OUTPUT $action;
            """
            )

            merge_results = cursor.fetchall()
            inserted = sum(1 for r in merge_results if r[0] == "INSERT")
            updated = sum(1 for r in merge_results if r[0] == "UPDATE")

            context.log.info("Unfolding dim.Organisation SOR hierarchy...")
            hierarchy = unfold_hierarchy(cursor, ORGANISATION_HIERARCHY, context.log)

            conn.commit()

            cursor.execute("SELECT COUNT(*) FROM [dim].[Organisation]")
            total_rows = cursor.fetchone()[0]
        finally:
            cursor.close()

    context.log.info(
        f"dim.Organisation: {inserted} inserted, {updated} updated, "
        f"{flags_synced} flags synced from ref, {hierarchy['hierarchy_updated']} hierarchy "
        f"rows refreshed, {total_rows} total"
    )

    return dg.MaterializeResult(
        metadata={
            "inserted": inserted,
            "updated": updated,
            "flags_synced": flags_synced,
            **hierarchy,
            "total_rows": total_rows,
            "method": "sql_merge_from_ref",
        }
    )
