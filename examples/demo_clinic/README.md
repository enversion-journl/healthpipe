<!--
  SPDX-FileCopyrightText: 2026 Enversion Journl ApS
  SPDX-License-Identifier: AGPL-3.0-or-later

  This file is part of Healthpipe. See the LICENSE file in the project
  root for the full AGPL-3.0 license text.
-->

# Example: Demo Clinic, a first pipeline from source to DSO

This example loads a small made-up source into the devcontainer SQL Server. Then it runs
the source through the three layers DSI, DSA and DSO. Demo Clinic is a fictional group
of blood donation clinics. All names and values are made up. The donor codes (`P001` to
`P009`) are pseudonyms and identify no real person.

The example shows the dimensional path: archive, staging, map, dimension, fact and the
DSO sync. It does not show the FHIR path.

## What the example contains

| File | Layer | Purpose | In a real source |
|---|---|---|---|
| `source/demo_clinic_source.sql` | source | Creates the database `demo_clinic` with `dbo.clinic` (3 rows) and `dbo.donation` (9 rows) | the source system |
| `source/load_source.py` | source | Runs `demo_clinic_source.sql` against the devcontainer SQL Server | - |
| `ddl/*.sql`, `ddl_assets.py` | DDL | Create the `arc`, `map`, `dim` and `fct` tables, with the unknown member `-1` | `etl/infrastructure/ddl/`, `etl/infrastructure/assets/` |
| `dsi.py` | DSI | Extracts the source into `ext.*` and archives it into `arc.*` | `etl/DSI/mssql/extract/`, `etl/DSI/mssql/archive/` |
| `dsa.py` | DSA | Builds `stg.*`, `map.*`, `dim.DemoClinic` and `fct.DemoDonation` | `etl/DSA/SQL/staging/`, `map/`, `dim/`, `fct/` |
| `dso.py` | DSO | Copies the dimension and the fact to the DSO database | `etl/DSO/load/` |
| `data_lineage/*.yml` | docs | Lineage of `dim.DemoClinic` and `fct.DemoDonation` | `etl/data_lineage/` |
| `definitions.py` | - | The Dagster code location of the example | `etl/definitions.py` |
| `show_result.py` | - | Prints the row count of each table and the result in DSO | - |

The unit test `etl/tests/unit/test_example_demo_clinic.py` checks that the code location
loads and that the DDL, the DSA SQL and the lineage name the same columns.

The code location uses the framework of the platform: the DFM extract factory, the archive
merge, the DFM run log, the type 1 MERGE builder and the DSO sync through the linked
server. It also holds the platform assets that create the schemas, the migrations, the DFM
tables and the linked server.

## The data flow

| Layer | Asset | Table | Rows |
|---|---|---|---|
| source | - | `demo_clinic.dbo.clinic`, `dbo.donation` | 3, 9 |
| DSI | `ext_demo_clinic_clinic`, `ext_demo_clinic_donation` | `staging.ext.demo_clinic_*` | 3, 9 |
| DSI | `arc_demo_clinic_clinic`, `arc_demo_clinic_donation` | `staging.arc.demo_clinic_*` | 3, 9 |
| DSA | `stg_dim_DemoClinic` | `staging.stg.dim_DemoClinic` | 3 |
| DSA | `map_DemoClinic` | `staging.map.DemoClinic` | 4 |
| DSA | `dim_DemoClinic` | `staging.dim.DemoClinic` | 4 |
| DSA | `stg_fct_DemoDonation` | `staging.stg.fct_DemoDonation` | 9 |
| DSA | `map_DemoDonation` | `staging.map.DemoDonation` | 9 |
| DSA | `fct_DemoDonation` | `staging.fct.DemoDonation` | 9 |
| DSO | `dso_sync_dim_DemoClinic`, `dso_sync_fct_DemoDonation` | `dso.dim.DemoClinic`, `dso.fct.DemoDonation` | 4, 9 |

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
   python examples/demo_clinic/source/load_source.py
   ```

2. Point the DSO linked server to the local staging database. Dagster reads the root
   `.env` and overrides shell variables, so set the value in `.env`:

   ```bash
   sed -i 's/^MSSQL_LINKED_SERVER_DB=.*/MSSQL_LINKED_SERVER_DB=staging/' .env
   ```

3. Materialize the last asset and all assets before it, in one run:

   ```bash
   PYTHONPATH=etl:examples dagster asset materialize -m demo_clinic.definitions --select "*dso_sync_fct_DemoDonation"
   ```

4. Print the result:

   ```bash
   python examples/demo_clinic/show_result.py
   ```

To see the asset graph in the Dagster UI, run `uvx --from rust-just just example-ui` and
open http://localhost:3000. Select the assets and click **Materialize selected**.

## Recorded run

This output comes from a new devcontainer stack on an x86 Linux host (GitHub
`ubuntu-latest`). `devcontainer up` took 9 to 43 minutes, and `just example` took 54 to 102 seconds.

```text
$ uvx --from rust-just just example
demo_clinic.dbo.clinic: 3 rows
demo_clinic.dbo.donation: 9 rows
...
RUN_SUCCESS - Finished execution of run for "__ASSET_JOB".
source demo_clinic.dbo.clinic                3 rows
source demo_clinic.dbo.donation              9 rows
DSI    staging.arc.demo_clinic_clinic        3 rows
DSI    staging.arc.demo_clinic_donation      9 rows
DSA    staging.stg.dim_DemoClinic            3 rows
DSA    staging.map.DemoClinic                4 rows
DSA    staging.dim.DemoClinic                4 rows
DSA    staging.stg.fct_DemoDonation          9 rows
DSA    staging.map.DemoDonation              9 rows
DSA    staging.fct.DemoDonation              9 rows
DSO    dso.dim.DemoClinic                    4 rows
DSO    dso.fct.DemoDonation                  9 rows

(None, 'Unknown', 1, Decimal('455.0'))
('C01', 'Northside Clinic', 3, Decimal('450.0'))
('C02', 'Harbour Clinic', 3, Decimal('460.0'))
('C03', 'Old Town Clinic', 2, Decimal('435.0'))
```

The last four lines are the donations in DSO for each clinic: the clinic code, the name,
the number of donations and the average volume in millilitres. The first line is the unknown
clinic `-1`.

The CI job `example` runs the example on each pull request. It compares the output of
`show_result.py` with [`expected_result.txt`](expected_result.txt), after the first run
and after a second run.

## How to read the result

- Row `-1` in `map.DemoClinic` and `dim.DemoClinic` is the unknown member. The DDL
  inserts it.
- The source has the clinic code `'c03 '`. Staging trims it and makes it upper case,
  so the CleanCode is `DEMOCLINIC_C03`, and donations 7 and 8 (`'C03'`) find the clinic.
- Donation 9 names the clinic `C99`, which the source does not have. The fact keeps the
  donation, with `dw_ek_DemoClinic = -1`.
- The closed clinic `C03` stays in the dimension with `active = 0`.

## Run the example again

Run `just example` again. The second run gives the same result: the maps are
insert-only, the MERGE changes no row, and the delta extract of `dbo.donation` reads only
rows that are newer than the archive.
