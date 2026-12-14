# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""Print the row count of each Demo Weather table, layer by layer, and the DSO result."""

import os
import sys

import pymssql

HOST = os.getenv("MSSQL_BOOTSTRAP_HOST", "mssql")
PORT = os.getenv("MSSQL_BOOTSTRAP_PORT", "1433")
SA_PASSWORD = os.getenv("MSSQL_SA_PASSWORD", "tempPassword1!")

TABLES = [
    ("source", "demo_weather.dbo.station"),
    ("source", "demo_weather.dbo.reading"),
    ("DSI", "staging.arc.demo_weather_station"),
    ("DSI", "staging.arc.demo_weather_reading"),
    ("DSA", "staging.stg.dim_DemoStation"),
    ("DSA", "staging.map.DemoStation"),
    ("DSA", "staging.dim.DemoStation"),
    ("DSA", "staging.stg.fct_DemoReading"),
    ("DSA", "staging.map.DemoReading"),
    ("DSA", "staging.fct.DemoReading"),
    ("DSO", "dso.dim.DemoStation"),
    ("DSO", "dso.fct.DemoReading"),
]

RESULT_SQL = """
    SELECT d.station_code, d.station_name, COUNT(*) AS readings,
           CAST(AVG(f.temperature_c) AS DECIMAL(5, 2)) AS avg_temperature_c
    FROM dso.fct.DemoReading f
    INNER JOIN dso.dim.DemoStation d ON d.dw_ek_DemoStation = f.dw_ek_DemoStation
    GROUP BY f.dw_ek_DemoStation, d.station_code, d.station_name
    ORDER BY f.dw_ek_DemoStation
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
