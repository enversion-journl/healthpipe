<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Example: Demo Weather, a first pipeline from source to DSO

This example loads a small made-up source into the devcontainer SQL Server. Then it runs
the source through the three layers DSI, DSA and DSO. Demo Weather is a fictional network
of weather stations. All names and values are made up, and the data contains no personal
data.

The example shows the dimensional path: archive, staging, map, dimension, fact and the
DSO sync. It does not show the FHIR path.

## What the example contains

| File | Layer | Purpose | In a real source |
|---|---|---|---|
| `source/demo_weather_source.sql` | source | Creates the database `demo_weather` with `dbo.station` (3 rows) and `dbo.reading` (8 rows) | the source system |
| `source/load_source.py` | source | Runs `demo_weather_source.sql` against the devcontainer SQL Server | - |
| `ddl/*.sql`, `ddl_assets.py` | DDL | Create the `arc`, `map`, `dim` and `fct` tables, with the unknown member `-1` | `etl/infrastructure/ddl/`, `etl/infrastructure/assets/` |
| `dsi.py` | DSI | Extracts the source into `ext.*` and archives it into `arc.*` | `etl/DSI/mssql/extract/`, `etl/DSI/mssql/archive/` |
| `dsa.py` | DSA | Builds `stg.*`, `map.*`, `dim.DemoStation` and `fct.DemoReading` | `etl/DSA/SQL/staging/`, `map/`, `dim/`, `fct/` |
| `dso.py` | DSO | Copies the dimension and the fact to the DSO database | `etl/DSO/load/` |
| `data_lineage/*.yml` | docs | Lineage of `dim.DemoStation` and `fct.DemoReading` | `etl/data_lineage/` |
| `definitions.py` | - | The Dagster code location of the example | `etl/definitions.py` |
| `show_result.py` | - | Prints the row count of each table and the result in DSO | - |

The unit test `etl/tests/unit/test_example_demo_weather.py` checks that the code location
loads and that the DDL, the DSA SQL and the lineage name the same columns.

The code location uses the framework of the platform: the DFM extract factory, the archive
merge, the DFM run log, the type 1 MERGE builder and the DSO sync through the linked
server. It also holds the platform assets that create the schemas, the migrations, the DFM
tables and the linked server.

## The data flow

| Layer | Asset | Table | Rows |
|---|---|---|---|
| source | - | `demo_weather.dbo.station`, `dbo.reading` | 3, 8 |
| DSI | `ext_demo_weather_station`, `ext_demo_weather_reading` | `staging.ext.demo_weather_*` | 3, 8 |
| DSI | `arc_demo_weather_station`, `arc_demo_weather_reading` | `staging.arc.demo_weather_*` | 3, 8 |
| DSA | `stg_dim_DemoStation` | `staging.stg.dim_DemoStation` | 3 |
| DSA | `map_DemoStation` | `staging.map.DemoStation` | 4 |
| DSA | `dim_DemoStation` | `staging.dim.DemoStation` | 4 |
| DSA | `stg_fct_DemoReading` | `staging.stg.fct_DemoReading` | 8 |
| DSA | `map_DemoReading` | `staging.map.DemoReading` | 8 |
| DSA | `fct_DemoReading` | `staging.fct.DemoReading` | 8 |
| DSO | `dso_sync_dim_DemoStation`, `dso_sync_fct_DemoReading` | `dso.dim.DemoStation`, `dso.fct.DemoReading` | 4, 8 |

The map table and the dimension have one row more than the source: the unknown member
`-1`.

## Before you start

1. Open the repository in the devcontainer. See the [Quick start](../../README.md#quick-start).
2. Open a terminal in the devcontainer. Run all commands from the repository root.

## Run the example

```bash
uvx --from rust-just just example
```

`just example` does these steps:

1. Load the source data into SQL Server:

   ```bash
   python examples/demo_weather/source/load_source.py
   ```

2. Point the DSO linked server to the local staging database. Dagster reads the root
   `.env` and overrides shell variables, so set the value in `.env`:

   ```bash
   sed -i 's/^MSSQL_LINKED_SERVER_DB=.*/MSSQL_LINKED_SERVER_DB=staging/' .env
   ```

3. Materialize the last asset and all assets before it, in one run:

   ```bash
   PYTHONPATH=etl:examples dagster asset materialize -m demo_weather.definitions --select "*dso_sync_fct_DemoReading"
   ```

4. Print the result:

   ```bash
   python examples/demo_weather/show_result.py
   ```

To see the asset graph in the Dagster UI, run `uvx --from rust-just just example-ui` and
open http://localhost:3000. Select the assets and click **Materialize selected**.

## Recorded run

This output comes from a new devcontainer stack on an x86 Linux host (GitHub
`ubuntu-latest`). `devcontainer up` took 9 to 43 minutes, and `just example` took 93 to 102 seconds.

```text
$ uvx --from rust-just just example
demo_weather.dbo.station: 3 rows
demo_weather.dbo.reading: 8 rows
...
RUN_SUCCESS - Finished execution of run for "__ASSET_JOB".
source demo_weather.dbo.station              3 rows
source demo_weather.dbo.reading              8 rows
DSI    staging.arc.demo_weather_station      3 rows
DSI    staging.arc.demo_weather_reading      8 rows
DSA    staging.stg.dim_DemoStation           3 rows
DSA    staging.map.DemoStation               4 rows
DSA    staging.dim.DemoStation               4 rows
DSA    staging.stg.fct_DemoReading           8 rows
DSA    staging.map.DemoReading               8 rows
DSA    staging.fct.DemoReading               8 rows
DSO    dso.dim.DemoStation                   4 rows
DSO    dso.fct.DemoReading                   8 rows

(None, 'Unknown', 1, Decimal('4.50'))
('ST01', 'Hilltop', 3, Decimal('-0.50'))
('ST02', 'Lakeside', 3, Decimal('1.83'))
('ST03', 'Old Mill', 1, Decimal('1.00'))
```

The last four lines are the readings in DSO for each station: the station code, the name,
the number of readings and the average temperature. The first line is the unknown
station `-1`.

The CI job `example` runs the example on each pull request. It compares the output of
`show_result.py` with [`expected_result.txt`](expected_result.txt), after the first run
and after a second run.

## How to read the result

- Row `-1` in `map.DemoStation` and `dim.DemoStation` is the unknown member. The DDL
  inserts it.
- The source has the station code `'st03 '`. Staging trims it and makes it upper case,
  so the CleanCode is `DEMOSTATION_ST03`, and reading 7 (`'ST03'`) finds the station.
- Reading 8 names the station `ST99`, which the source does not have. The fact keeps the
  reading, with `dw_ek_DemoStation = -1`.
- The inactive station `ST03` stays in the dimension with `active = 0`.

## Run the example again

Run `just example` again. The second run gives the same result: the maps are
insert-only, the MERGE changes no row, and the delta extract of `dbo.reading` reads only
rows that are newer than the archive.
