# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Print the row count of each Demo Clinic table, layer by layer, and the DSO result."""

import os
import sys

import pymssql

HOST = os.getenv("MSSQL_BOOTSTRAP_HOST", "mssql")
PORT = os.getenv("MSSQL_BOOTSTRAP_PORT", "1433")
SA_PASSWORD = os.getenv("MSSQL_SA_PASSWORD", "tempPassword1!")

TABLES = [
    ("source", "demo_clinic.dbo.clinic"),
    ("source", "demo_clinic.dbo.donation"),
    ("DSI", "staging.arc.demo_clinic_clinic"),
    ("DSI", "staging.arc.demo_clinic_donation"),
    ("DSA", "staging.stg.dim_DemoClinic"),
    ("DSA", "staging.map.DemoClinic"),
    ("DSA", "staging.dim.DemoClinic"),
    ("DSA", "staging.stg.fct_DemoDonation"),
    ("DSA", "staging.map.DemoDonation"),
    ("DSA", "staging.fct.DemoDonation"),
    ("DSO", "dso.dim.DemoClinic"),
    ("DSO", "dso.fct.DemoDonation"),
]

RESULT_SQL = """
    SELECT d.clinic_code, d.clinic_name, COUNT(*) AS donations,
           CAST(AVG(CAST(f.volume_ml AS DECIMAL(6, 1))) AS DECIMAL(6, 1)) AS avg_volume_ml
    FROM dso.fct.DemoDonation f
    INNER JOIN dso.dim.DemoClinic d ON d.dw_ek_DemoClinic = f.dw_ek_DemoClinic
    GROUP BY f.dw_ek_DemoClinic, d.clinic_code, d.clinic_name
    ORDER BY f.dw_ek_DemoClinic
"""


def main() -> int:
    conn = pymssql.connect(server=HOST, port=PORT, user="sa", password=SA_PASSWORD)
    cursor = conn.cursor()
    for layer, table in TABLES:
        database, schema, name = table.split(".")
        cursor.execute(f"SELECT COUNT(*) FROM [{database}].[{schema}].[{name}]")
        print(f"{layer:<7}{table:<36}{cursor.fetchone()[0]:>3} rows")
    print()
    cursor.execute(RESULT_SQL)
    for row in cursor.fetchall():
        print(row)
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
