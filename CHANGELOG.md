# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). While
the major number is 1, a release with a **Breaking:** entry increases the minor number,
for example from 1.0.8 to 1.1.0. All other releases increase the patch number, for
example from 1.0.8 to 1.0.9.

## [Unreleased]

## [1.3.3] - 2026-12-15

### Added

- The Demo Clinic example in `examples/demo_clinic`: a made-up source with 3 blood
  donation clinics and 9 donations with pseudonymous donor codes, from DSI through DSA
  (`dim.DemoClinic`, `fct.DemoDonation`) to DSO. `just example` runs it, and
  `just example-ui` shows it in the Dagster UI. The CI job `example` runs it.

### Removed

- The Demo Weather example `examples/demo_weather`. The Demo Clinic example replaces it.

## [1.3.2] - 2026-12-14

### Added

- The Demo Weather example in `examples/demo_weather`: a made-up source with 3 weather
  stations and 8 readings, from DSI through DSA (`dim.DemoStation`, `fct.DemoReading`)
  to DSO. `just example` runs it, and `just example-ui` shows it in the Dagster UI.
- CI job `example` that runs the example in the devcontainer on x86 Linux and compares
  the row counts with `examples/demo_weather/expected_result.txt`.

### Changed

- The devcontainer gives `healthpipe.egg-info` to the `vscode` user after the editable
  install. Before, `uv run` failed on a Linux host, because root owned the directory.

### Removed

- The example `examples/example_source`. The Demo Weather example replaces it.

## [1.3.1] - 2026-12-14

### Added

- `fhir.RelatedPerson` from DATAFORDELER (CPR): the current spouse or registered partner
  of a citizen. The view `vw_fhir.RelatedPerson` shows the personal number only when the
  spouse is a known patient without name and address protection.
- `fhir.Patient` has the columns `legal_gender_change_date`, `person_status_code`,
  `person_status_date`, `parish_code` and `parish_name` from the CPR register.
  `fhir.Patient_Address` has `parish_code` and `parish_name`, and it also keeps the
  historical CPR addresses.
- `dim.Borger` has the columns `statuskode`, `statusdato`, `doedsdato`,
  `juridisk_koensskifte_dato` and `aegtefaelle_cpr_nummer`.
- `fhir.ServiceRequest` has the fields of the rehabilitation plan: `plan_version`,
  `notification_identifier`, `sender_afdeling_kode` and `sender_afdeling_kodetekst`.
- `fct.DRGKontakt`, `fct.Udredningsforloeb` and `fct.UdredningsretMarkoer` have
  `dw_sk_Borger` and `populationsansvar`.
- `dim.Kontoplan` has more columns from SYDAX: the main account, the cost center
  (`dw_ek_Okosted`), the department, the segments and the validity periods.
- The IFDB archive unpacks the XML of the activity results and the RIS services into
  their own archive tables. A new schedule loads their history.
- DQA reconciles the FHIR child tables with their SQL-on-FHIR views. DQA runs the
  archive remediation of MySupply automatically after the weekly check.

### Changed

- `dim.Postering` also reads `Kreditor.Kreditor` and `Finans.Finanskonto` from SYDAX. The
  creditor transaction bridge uses `ref_VendTransId` as its key. Migrations reset the
  checkpoints, so the next run builds the bridge, `dim.Postering` and the journal lines
  again.
- `dim.Kontoplan` finds the main account through the link table, and the path through the
  cost center of the account. A migration resets its DSO checkpoint, so the next run
  syncs it in full.
- `fct.DRGKontakt` also reads the diagnoses and the procedures of SDS DRG.
- RIS orders get their diagnosis, the episode of the diagnosis and the requester. A
  migration resets the checkpoint of `fhir.ServiceRequest`, so the next run posts the
  referrals and the RIS orders again.
- The IFDB timestamps have the Danish UTC offset. New FHIR resource IDs are UUIDv7.
- `dim.Okosted` derives `active` for the parent nodes and the outdated codes.
- MySupply loads the late fee and discount rows.
- The daily IFDB chain starts at 23:00. The DRG queue starts at 07:00 and skips a run while
  the DRG publish job runs. The full-load sensor and the SFI completion sensor are off by
  default.
- The default `max_concurrent` of the executor is 16, not 8.
- The OS2mo delivery files have the prefix `region_`, for example
  `region_okosted_<YYYYMMDD_HHMMSS>.csv`.
- `python -m utils.fhir.fhir_helper open` compares the host of a profile URL, not a
  part of the URL text, before it selects the base URL.
- `etl/docs/data_protection.md` describes `MSSQL_TRUST_SERVER_CERTIFICATE`,
  `LDAP_TLS_VALIDATE` and `LDAP_TLS_CA_FILE` correctly.
- CodeQL, Scorecard and dependency review always run. A repository variable no longer
  switches them off.
- CodeQL does not analyze the test folders `etl/tests` and `etl/scripts/tests`
  (`.github/codeql/codeql-config.yml`).
- `.gitignore` and `.dockerignore` no longer list the folders of local editor tools.

### Removed

- The devcontainer no longer sets up commit signing. Each commit needs a DCO sign-off
  (`git commit -s`).

## [1.3.0] - 2026-12-14

### Added

- `fct.Ordrelinje` from ILS (order lines from `dbo.ordvare`).
- `fct.Varemodtagelse` and `dim.Varemodtagelse` from ILS (goods receipts from
  `dbo.ordvlev`).
- `fct.Indkoeb` from ILS (posted invoice lines from `dbo.indkob`).
- `dim.Personale` and `bridge.PersonaleKonto` from EPJI and SilkeborgData. A person is
  the EPJ accounts that share a region ID, or one account that no group collects.
- `sec.ADGruppe` and `sec.ADGruppeMedlem` with the AD groups and their members. The DSO
  sync copies them.
- The IFDB archive also loads the `RESSOURCE` table from BOM IFDB.
- `dim.SHAK`, `dim.SHAKAlike` and `dim.Okosted` have hierarchy columns
  `kode_niveau<n>` and `navn_niveau<n>`.
- The FHIR tables have the column `populationsansvar` (population responsibility).
  `fhir.Encounter_Location` and `fhir.Encounter_BedSpace` also have `dw_ek_Borger`,
  `dw_sk_Borger` and `dw_ek_Organisation`. `fhir.Bed` has `dw_ek_Organisation`.
- `dim.ILSBruger` also has derived users (`er_udledt = 1`): user values on the ILS
  transactions that are not initials or a user ID in `zz_oper`.
- `MSSQL_TRUST_SERVER_CERTIFICATE` and `LDAP_TLS_VALIDATE` / `LDAP_TLS_CA_FILE` control
  the certificate validation for SQL Server and LDAP.
- DQA reconciles the MySupply archive with the source, and it can replay and soft-delete
  archive gaps for MSSQL sources. DQA also reconciles `fhir.CarePlan_Activity` and checks
  the dw keys of the FHIR tables.
- The archive accepts a date column and its own delete values in `source_delete_column`.
- Ruff checks for server-local time (`DTZ003`, `DTZ005`, `DTZ011`), also in a
  pre-commit hook.
- The devcontainer can sign commits with the SSH key of the developer. Signing is off
  by default. Set `GIT_COMMIT_SIGNING=true` in `.devcontainer/.env` to switch it on.

### Changed

- **Breaking:** `dim.UdredningsretEgenskaber` is now `dim.Udredningsforloeb`, and
  `dim.DRGKontaktEgenskaber` is now `dim.DRGKontakt`. The migration renames the tables
  and keeps the rows. Change each query that uses the old names.
- **Breaking:** The ILS user columns are now keys to `dim.ILSBruger`. Change each query
  that reads the old columns:
  - `dim.ILSLeverandoer`: `opr_bruger` and `ajourfoert_bruger` become
    `dw_ek_ILSBruger_oprettet_af` and `dw_ek_ILSBruger_ajourfoert_af`.
  - `dim.ILSVare`: `opr_bruger` and `opr_bruger_navn` become
    `dw_ek_ILSBruger_oprettet_af`.
  - `dim.Aftale`: `bruger` becomes `dw_ek_ILSBruger_ajourfoert_af`.
  - `dim.Ordre` no longer has `ordre_oprettet_af`, `ajourfoert_bruger`,
    `dato_tid_ajourfoert`, `dw_ek_Dato_ajourfoert`, `dw_ek_ILSBruger_oprettet_af` and
    `ilsbruger_match_kilde`. `fct.Ordre` has `dw_ek_ILSBruger_oprettet_af`,
    `dw_ek_ILSBruger_ajourfoert_af`, `dato_tid_ajourfoert` and `dw_ek_Dato_ajourfoert`.
  - `dim.Vareudlevering` no longer has `bruger`. `fct.Vareudlevering` has
    `dw_ek_ILSBruger_ajourfoert_af`, `dato_tid_ajourfoert` and `dw_ek_Dato_ajourfoert`.
- **Breaking:** `dim.Aftale` and `fct.AftaleVarePris` replace `dw_ek_Kreditor` with
  `dw_ek_ILSLeverandoer`. `fct.Vareudlevering` also has `dw_ek_ILSLeverandoer`.
  `dim.Aftale` loads only from the agreement headers (`dbo.lafth`, `dbo.lafthsgh`), not
  from `dbo.laftd` and `dbo.lev`.
- **Breaking:** `fct.Postering` renames `ref_ledgertrans_id` to `bk_ref_ledgertrans_id`,
  and its primary key is now `dw_ek_Postering`. `dim.Postering` no longer has
  `ref_ledgertrans_id`.
- **Breaking:** `dim.AfdelingLagerbeholdningEgenskaber` and
  `dim.LagerbeholdningEgenskaber` no longer have `lnr`.
- **Breaking:** `dim.Borger` has one row for each change in population responsibility
  for a citizen with name and address protection, not one row for each address period.
  Population responsibility follows the municipality of the version, also for protected
  citizens.
- **Breaking:** A migration drops the ERP views on DSO, except
  `vw_fct.Vareudlevering_ReeltForbrug` and `vw_dim.Dato`, and the function
  `sec.BeskytDimLeverandoervare_v1`. Other migrations drop `vw_fct.Ordrelinje` and
  `vw_fhir.Patient_Address`. Read the tables or make your own views.
- **Breaking:** DSO no longer has `ref.PatientToBorger`, `ref.Patient_Address_To_Borger`,
  `ref.PatientIdentity`, `ref.Organisation`, `ref.FakturaToPostering`,
  `ref.KMDFakturalinjeUNSPSCMatch` and `ref.FakturalinjeMatchKeys`. The DSO sync no longer
  copies them. Use the dimensions.
- `dim.ean` is now `dim.EAN`.
- `fhir.Encounter_Location` has rows only for ward stays. The next run is a full load
  that marks the other rows deleted.
- The next run of `dim.ILSBruger` reads all candidates, because a migration resets its
  checkpoint.
- The OS2mo delivery uses the new file format with 7 columns. OS2mo ends a code that is
  no longer in the file, and opens it again when it comes back. `OS2MO_FILE_STORE`
  selects the file store (`EXPORTS` or `INSIGHTS`).
- The SDS Udredningsret ingest runs at 04:15, not at 02:00, so it loads a delivery in
  the night that it arrives.
- The practitioner job also builds `dim.Personale`.
- The technical timestamps (`dw_timestamp_*`, checkpoints, archive and load logs) are
  in UTC. On a server in Danish time, new rows are one to two hours earlier than before.
  The migrations do not change the existing rows.
- The CPR load reads a full extract after a change extract of the same production date.
- `dim.Borger` gets changes in `fhir.Patient` also when the ref tables do not change.
- `fhir.Encounter` follows the changes in `arc.ifdb_location`.
- The KMD UNSPSC match makes rows in a delta run, and fails when it cannot.
- All sources and facts clean the CVR number for `clean_code_Kreditor` in the same way.
- The full-load sensor starts by itself after a release.
- The NemHandel extract fails when the NemHandel API fails.
- The HAIBA file type is not case-sensitive.
- The AD load stops for approval when its guard blocks a change.
- The ERP and organisation jobs build the code systems and maps that they read.
- The code-server image does not contain the development tools.
- Dependabot does not update Black, because a new major version changes the code format.

## [1.2.0] - 2026-11-06

### Added

- `.env.template` and the configuration reference describe the deployment-mode variables
  `DAGSTER_CODE_LOCATION_NAME`, `DAGSTER_BRANCH_POSTFIX`, `DAGSTER_ENVIRONMENT` and
  `DQA_ENVIRONMENT`. They control the schedules, the sensors and the release gate.
- An upgrade guide, `etl/docs/upgrading.md`, with the backup set, the upgrade steps, the
  checks, the rollback policy and the restore order.
- A data protection page, `etl/docs/data_protection.md`, with the stores of personal
  data, the limits of the CPR masking, retention, erasure and encryption.
- A deployment guide, `etl/docs/deployment.md`, with the production components, the
  configuration, the first start and the parts that are specific to one region.
- Each release publishes the code-server images to
  `ghcr.io/enversion-journl/healthpipe-code-server` and
  `ghcr.io/enversion-journl/healthpipe-code-server-base`, with an SBOM and a provenance
  attestation. The release also has the SPDX SBOMs as assets.
- `GOVERNANCE.md` describes the maintainers, the decisions, the community support and
  the license. `ADOPTERS.md` lists the organizations that use Healthpipe.

### Changed

- **Breaking:** The SOR code system property that marks the own organization tree is now
  `regionOrganization`, and the root code of the requester and warehouse code systems is
  now `REGION_ROOT`. Change each query and export filter that uses the old names, and
  load the code systems again.
- The requester code system puts each hospital under the region root, except the rows
  whose name contains `Region `. Before, a placeholder name made this check useless.
- The Udredningsret classification shows the code `1083` itself as the residence region
  text, because the public code has no name for that region.
- The bug report form tells the reporter to replace CPR numbers and patient data with
  made-up values.
- CONTRIBUTING describes how a merged pull request stays after a release, and points to
  the local workflow and the repo tour.

## [1.1.1] - 2026-11-06

### Changed

- The operations guide no longer describes the Python fallback of the DSO sync, which
  1.1.0 removed. A linked server that is not available fails the asset.
- `just typecheck` also runs `mypy --strict etl/utils`, the step that CI requires. The
  definition of done in CONTRIBUTING and in the PR template includes `just typecheck`.
- Dependabot does not update the Dagster packages and the major version of `pandas`,
  because the source pins them together.
- The devcontainer guide names only VS Code.
- The workflows use new versions of the GitHub Actions, for example `actions/upload-artifact`
  7 and `actions/setup-python` 7.

### Removed

- Configuration entries for files and tools that the repository does not have: the
  `[tool.ruff.format]` section, a mypy exclude and a large-file exclude.

## [1.1.0] - 2026-11-05

### Added

- Order tables `dim.Ordre` and `fct.Ordre` from ILS (one row for each order header).
  `fct.Ordre` has the freight and fee amounts of the order.
- Demographic dimension `dim.BorgerDemografi` from Datafordeler (CPR) and IFDB. It has
  one row for each combination of region, municipality, postal code, parish, gender,
  birth year and birth month, and no citizen identifiers. `dim.Borger` has the new key
  `dw_ek_BorgerDemografi` and the new columns `sogn_id` and `sognenavn`, which are
  empty for now.
- The OS2mo export also delivers the ILS stores and the EAN codes.
- `.env.template` has the folder and encoding variables of the SDS file-drop sources
  and the LDAP connection variables.
- `just example` loads a made-up example source and runs a first pipeline in the
  devcontainer. The README shows it as the first run.
- A `justfile` with the CI and devcontainer commands.
- A configuration reference page, `etl/docs/configuration.md`, made from
  `.env.template` in each release.
- An operations guide for logs, health checks, errors and backup.
- A Dependabot configuration for the Python dependencies and the GitHub Actions.

### Changed

- `fhir.Practitioner` also loads the EPJ accounts from EPJI, with one row for each
  account. The new columns `identifier_staff` and `identifier_regionsid` identify an
  EPJI account. The SilkeborgData rows keep one row for each person. One daily job,
  `practitioner_daily_job`, loads both sources.
- `fhir.Location` merges the SOR units from BOM IFDB with the IFDB locations. The new
  columns `meta_source`, `source_bom_ifdb` and `source_ifdb` show the source of each row.
- **Breaking:** The DSO sync writes only through the linked server, because the Python
  fallback is removed. Set the `MSSQL_LINKED_SERVER_*` variables before you run a DSO
  sync. Without a linked server, the sync fails and its checkpoint does not move.
- **Breaking:** The DQA check type `archive_reconciliation` is now
  `source_archive_reconciliation`, and `source_reconciliation` is now
  `archive_fhir_reconciliation`. A migration renames the stored results. Change each
  query that filters on the old names.
- The ten ILS tables with a `sysdato` delta read with a lookback of two days. A
  migration resets their archive checkpoints, so that the next run reads them again in
  full and loads the changes that the old delta did not read.
- `dim.Kreditor` no longer makes CVR members from ILS suppliers of the type `Person`. A
  migration removes the members that came only from these suppliers.
- The IFDB FHIR full load starts when the daily chain is complete. The schedule
  `ifdb_fhir_fuldload_nightly_schedule` is now `ifdb_fhir_fuldload_schedule`, and it is
  stopped by default. If you started the old schedule, start the new schedule.
- The IFDB cycle no longer waits for `PatientJob`.
- The OS2mo deliveries always have the `gyldig_fra` and `gyldig_til` values.
- `populate_security` stops before it writes when an AD lookup fails.
- The DQA does not reconcile the reference tables that the DSO sync does not copy.
- The data sources are Dagster resources. The archive DDL is in
  `etl/infrastructure/ddl/sources/<source>/`, with one file for each table.
- Two migrations of 2026-10-07 have new names: `20261007_01_rolledomaene_rolle_p.sql` is
  now `20261007_02_rolledomaene_rolle_p.sql`, and
  `20261007_02_drop_unused_security_functions.sql` is now
  `20261007_03_drop_unused_security_functions.sql`. A database that applied the old
  names runs them again. Both migrations are idempotent.
- Updates of `pyasn1`, `msgpack`, `dnspython`, `pip` and `multidict` fix known
  vulnerabilities.
- The devcontainer mounts `.ssh` from `USERPROFILE` on Windows.
- CI installs the locked dependencies from `uv.lock`, and `etl/utils` must pass
  `mypy --strict`.
- CI fails on a dead relative link in the docs.
- The README, CONTRIBUTING and SECURITY.md describe the public setup, the PR flow and
  the advisory form.
- `.gitignore` ignores each `output/` folder, not only the root folder.
- The dependency review runs only when code scanning is on.

### Removed

- **Breaking:** The DSO database no longer has the schemas `ext`, `arc`, `map` and
  `stg`. A migration drops them. Read these tables in the staging database.
- `arc.ils_pmdm` no longer has the 18 columns that ILS removed from `dbo.pmdm`.
- The job `ifdb_dfm_full_job`.
- 28 unit tests that only repeated the source code.
- The internal deployment notes in the docs and in `.env.template`.

## [1.0.8] - 2026-11-03

### Added

- Dimension keys on more FHIR tables (IFDB). `fhir.Appointment`, `fhir.CarePlan`,
  `fhir.CarePlan_Activity`, `fhir.DocumentReference` and `fhir.Encounter` have the new
  columns `dw_ek_Borger`, `dw_sk_Borger` and `dw_ek_Organisation`. `fhir.ServiceRequest`
  has `dw_ek_Borger`, `dw_sk_Borger`, `dw_ek_Organisation_henvist_fra` and
  `dw_ek_Organisation_henvist_til`. `fhir.WardUnit` has `dw_ek_Organisation`. The value
  is `-1` when the platform cannot find the citizen or the organisation.

### Changed

- **Breaking:** The DSO writes the `dw_timestamp_*` columns in UTC. A migration
  changes the `dw_timestamp_*` defaults to UTC in staging and in the DSO. Change each
  query that reads a DSO `dw_timestamp_*` value as Danish local time.
- The OS2mo export also delivers the SOR units that are no longer active and the SOR
  units that become active later.
- `ext` tables from SilkeborgData keep the characters that are not in code page 1252.
- The SYDAX budget load waits for its archives.
- The DSO sync fails when it cannot connect to staging, and when the DSO has fewer
  rows than staging. The DSO sync state is in the DFM state.
- A full load of the SFI data stops the store refresh and the consumer indexes until
  the load is complete. The store loads its portions in the order of the source date.
- A retry of a FHIR batch upsert keeps the sub-batches that it wrote before.
- The logs mask CPR numbers in `context.log` and in the failure events.
- Three DQA checks no longer fail when there is no data error.
- `mssql-python` is pinned to 1.16.0. `filelock`, `certifi`, `uv` and `virtualenv`
  have new versions that fix pip-audit advisories.

## [1.0.7] - 2026-11-03

### Added

- Security seed: fixed test users in `sec.RolleDomaene` and `sec.RBOrganisation` for
  tests of the security views. The AD security load adds them only when
  `SECURITY_SEED_ENABLED` is `true`, and never in a production environment.

### Changed

- **Breaking:** `fhir.ServiceRequest_Recipient.recipient_key` is now the YDER number,
  the department code or the SOR code of the receiver (IFDB). It was
  `<ydernummer>|<afdelingskode>|<afsendelsestidspunkt>`. The old key merged receivers
  that have only a SOR code, so some receivers were missing. A migration deletes the
  rows with the old key and resets the checkpoint, and the next IFDB daily run loads
  all the rehabilitation plans again. Change each query that splits or stores the old
  key.
- The OS2mo export uses the column names of the agreed CSV file. A migration drops
  `export.CodesystemToOs2mo`, and the next export run creates and fills it again.
- The SFI store watermark follows the timestamps of the sources, with an overlap of
  three hours.
- A full load of the SQL-on-FHIR tables no longer uses the time budget of the daily
  chain. The index rebuild of the QuestionnaireResponse tables uses the row count.
- The `code-server-gitpoll` image reads the webserver URL again before each reload.
- The devcontainer installs the dependencies from `uv.lock`, as CI does.
- `pytest-xdist` is a dev dependency.

## [1.0.6] - 2026-10-27

### Added

- OS2mo integration. Each day, the platform uploads the SOR and Okosted code systems to
  OS2mo as full-load CSV files. It reads the OS2mo organisation units back into the
  archive table `arc.os2mo_org_unit`. `OS2MO_ENABLED` is `false` by default. Set the
  `OS2MO_*` variables in `.env.template` to use it.
- `fhir.EpisodeOfCare` has the new columns `dw_ek_Borger`, `dw_sk_Borger` and
  `dw_ek_Organisation`. `fhir.Location` has the new column `dw_ek_Organisation`. The
  value is `-1` when the platform cannot find the citizen or the organisation.
- `fhir.CarePlan_Activity` has the new column `outcome_codeable_concept_system` (the SKS
  code system).

### Changed

- **Breaking:** `fct.AftaleVarePris` has one row for each price version of an
  agreement line (`bk_prrowid`). It no longer has one row for each supplier item
  number. `dw_ek_Leverandoervare_1` to `dw_ek_Leverandoervare_4` replace
  `dw_ek_Leverandoervare` and match the price slots 1 to 4. The columns `kilder`,
  `maerke`, `linje_start` and `linje_slut` are removed. A migration empties
  `fct.AftaleVarePris`, `dim.Leverandoervare` and `bridge.LeverandoervareILSVare`, and
  the next load fills them again. Change your queries to the new grain and columns.
- **Breaking:** `dim.Okosted` has one row for each pair of number and level. The key
  `code_okosted` is now `<nummer>_NIVEAU_<niveau>`, and the new column `nummer` holds
  the SYDAX number. This removes the cycles in the parent hierarchy. A migration
  empties the Okosted tables and the SYDAX fact tables. Run a full load to fill them
  again. Change each query that uses `code_okosted` as the SYDAX number.
- **Breaking:** `fhir.CarePlan_Activity` renames `markoerkode` to
  `outcome_codeable_concept_code` and `markoer_display` to
  `outcome_codeable_concept_display`. Change your queries to the new names.
- **Breaking:** `fhir.EpisodeOfCare.period_start` and `period_end` change from
  `NVARCHAR(50)` to `DATETIME2(0)` in Danish local time. Change each query that reads
  the columns as text.
- **Breaking:** The resources no longer use default values for the database, FHIR and
  source connections. A missing environment variable gives a warning when the code
  location loads. Set all the variables in `.env.template`.
- The ERP to SOR concept maps (EAN, Lager, Okosted and Rekvirent) load only from the
  curated CSV files in `etl/DSI/csv_files/data/`. The fuzzy matching is removed. The
  public CSV files have only a header. Add your own mappings to them.
- `dim.Leverandoervare` and `bridge.LeverandoervareILSVare` no longer use the supplier
  item numbers of the ILS table `laftd`.
- `fhir.Questionnaire_item` keeps SFI codes that differ only in upper and lower case
  as separate rows. The key in staging is the new column `link_id_exact`.
- The soft-delete and ratio guards apply only to the citizen tables. The LPR3,
  SDS Udredningsret, HAIBA and FHIR child-resource loads no longer stop on them.
- The AD security load stops the swap of the organisation roles when the AD extract
  changes too many rows.
- The linked-server setup keeps the provider string and adds the user ID.
- The `code-server-gitpoll` image runs the code server as `dagster api grpc` and lets
  the active runs complete before it pulls new code.
- The source passes mypy without errors.

## [1.0.5] - 2026-10-19

### Added

- New source system: SilkeborgData (the payroll extract E26PERS). FHIR
  `fhir.Practitioner` (one row for each person) and `fhir.PractitionerRole` (one row
  for each employment episode) come from it.
- New source system: SDS LPR3 Grunddata. The `lpr3_ingest_job` loads the deliveries
  into the archive. No DSO table uses the data yet, and the schedule is stopped by
  default.
- SDS Udredningsret tables in the DSO: `fct.Udredningsforloeb` (one row for each
  assessment course), `fct.UdredningsretMarkoer` (one row for each delivered marker),
  `dim.UdredningsretEgenskaber`, `dim.UdredningsretKlassifikation` and
  `dim.Forloebsmarkoer`.
- Beds from IFDB: `fhir.WardUnit` and `fhir.WardUnit_Capacity` (ward units and their
  available and planned beds), `fhir.Bed`, `fhir.Encounter_BedSpace` (bed stays) and
  `fhir.Encounter_Absence` (absence periods).
- `fhir.Condition_henvisning` from IFDB (the referrals of a PAS diagnosis).
- `fhir.Observation_Speciale` from IFDB (the specialties of an SFI activity).
- `dim.ILSBruger` from ILS (one row for each ILS user).
- `dim.ILSLeverandoer` from ILS (one row for each ILS supplier number). It links to
  `dim.Kreditor` where the CVR number is known.
- `ref.ILSAendringslog` from ILS (the ILS change log as it is in the source).
- `codesystem.IFDBConcept` and `codesystem.IFDBProperties` (the code texts of IFDB).

### Changed

- **Breaking:** The FHIR supplementary-code tables have English names.
  `fhir.Condition_tillaegskode` is now `fhir.Condition_SupplementaryCode`, and
  `fhir.ServiceRequest_tillaegskode` is now `fhir.ServiceRequest_SupplementaryCode`.
  `fhir.Procedure_SupplementaryCode` replaces `fhir.Procedure_tillaegskode` and also
  loads from `IFDB.ADMINISTRATIVE_PROCEDURE`. The columns `tillaegskode_kode`,
  `tillaegskode_system` and `tillaegskode_display` are now `supplementary_code`,
  `supplementary_code_system` and `supplementary_code_display`. A migration removes the
  old tables and views. Change your queries to the new names.
- **Breaking:** `dim.Lager` renames `adr` to `adresse`, `postdi` to `postnummer` and
  `tlf` to `telefon`. Change your queries to the new names.
- **Breaking:** `fhir.Procedure` removes `body_site_display`.
- **Breaking:** `dim.Borger` has the new column `fhir_Patient_id` at position 3. A
  migration creates the views over `dim.Borger` again. Change each query that reads
  the columns by position.
- **Breaking:** A migration empties the DRG tables in staging and in the DSO. The next
  DRG load loads all deliveries again. The DRG tables are empty until that load is
  complete.
- `fhir.Patient` also gets data from HAIBA, SDS DRG and SDS Udredningsret. The new
  columns `meta_source` and `source_cpr`, `source_haiba`, `source_ifdb`,
  `source_sdsdrg` and `source_sdsudred` tell which sources contributed to the patient.
  The new columns `cpr_updated` and `municipality_code` come from the CPR register.
- `dim.Borger` and `fhir.Patient` no longer load from the CPR health-card table
  (`CPR.Sundhedskort`). `dim.Borger` has the new column `populationsansvar` (the
  hospital that is responsible for the municipality of the citizen) and the masking
  row `-99`.
- `dim.Aftale` has more columns from ILS: delivery days, the system date, freight and
  fee terms, the active flag and the user.
- `dim.Kreditor` has the new column `soegenavn_sydax` from SYDAX.
- `dim.Lager` has the warehouse owner and the shrinkage requisitioner as
  `dim.Rekvirent` keys, the default delivery days, the address and the active flag
  from ILS.
- `dim.Rekvirent` has the address and contact columns from ILS (`dbo.rekv` and
  `dbo.postdi`). `vw_dim.Rekvirent` masks them for home patients.
- `fhir.Procedure` has more columns from IFDB: the practitioner, the location, the
  home department, the source department codes, the source status code and the
  source timestamps.
- `fhir.ServiceRequest` has more referral columns from IFDB, for example the sender
  and the reason for completion.
- `fhir.Condition` has the new column `opdateret_tid` (the time IFDB last updated a
  PAS diagnosis).
- `fhir.Encounter_Location` holds only the department locations, and `fhir.Location`
  holds only the locations with a SOR code. The beds and the ward units are in the new
  bed tables.
- `dim.Dato` corrects its content: month and weekday names start with a capital
  letter, the holidays are calculated again, and the emergency-holiday columns include
  24 December and 31 December.
- A migration resets the Encounter child checkpoint. The next Encounter load adds the
  bed stays and the absence periods to the existing encounters.
- `dim.UNSPSC` no longer loads the tender categories. See "Removed".
- DRG and HAIBA detect a new delivery and load only then. A sensor publishes the DRG
  data after the load.
- The new CPR schedule loads one CPR delivery each day at 22:00.
- The new `ifdb_fhir_fuldload_nightly_schedule` loads the IFDB to FHIR history one
  window each night. It is stopped by default.
- `meta.DFMRunLog` records the user, the host and the table of the source connection
  of each extract run.
- `sec.RolleDomaene` accepts the role `P` (population responsibility for each
  security domain).

### Removed

- **Breaking:** The tender-category source (`unspsc_udbudskategori.csv`) and
  `arc.unspsc_udbudskategori`. `dim.UNSPSC` removes `beskrivelse_udbud`,
  `dw_source_udbud`, `udbudstype` and `udbudskategori_niveau_1` to
  `udbudskategori_niveau_4`, and deletes the codes that came only from that file.
- **Breaking:** The security functions `sec.BeskytPersonoplysning`,
  `sec.BeskytDimBorger` and `sec.HarAdgang`. Remove the calls to them from your own
  views.

### Security

- Upgrade pyjwt, urllib3 and virtualenv for known vulnerabilities.

## [1.0.4] - 2026-10-16

### Added

- New source system: EPJI.
- Location dimension `dim.SHAKAlike` from EPJI (the EPJI locations as a SHAK-like
  hierarchy). The CodeSystem tables `codesystem.SHAKAlikeConcept`,
  `codesystem.SHAKAlikeProperties` and `codesystem.SHAKAlikeHierarchy` and the ConceptMap
  `conceptmap.SHAKAlikeToSOR` (EPJI location to SOR) come with it.
- New source system: SDS Udredningsret (LPR_Udredningsret). The daily
  `udredningsret_ingest_job` loads the deliveries into the archive. No DSO table uses
  the data yet.
- Operator asset `careplan_genkoersel_nulstilling`. It deletes the CarePlan data and
  resets its load checkpoints before a full reload.

### Changed

- **Breaking:** The FHIR CarePlan from IFDB (all markers) has one living CarePlan for
  each person, not for each IFDB patient ID. `fhir.CarePlan.identifier_value` is now
  `<FHIR patient id>_alle_markoerer`. In each environment, run
  `careplan_genkoersel_nulstilling` (dry run first) and then a full load of the CarePlan
  assets and their DSO sync. The CarePlan load stops while `fhir.CarePlan` has rows with
  the old identifier.
- `fhir.CarePlan_Activity.markoer_display` comes from the IFDB `EVENT_CODE` as
  `<type>: <code>`, not from `EVENT_TEXT`. A marker that is removed from a living
  CarePlan gets `dw_is_deleted = 1`.
- **Breaking:** `fhir.SFI_datapoint_store` changes to a clustered columnstore with
  monthly partitions. A migration drops the old store, so `fhir.SFI_datapoint` is empty
  until the first refresh is complete. The refresh can take hours. Apply this release
  in a time window in which an empty `fhir.SFI_datapoint` is acceptable.
- The IFDB to FHIR pipeline is one daily job, `ifdb_dfm_daily_job`, with the schedule
  `ifdb_dfm_daily_schedule` at 06:00. It replaces `fhir_ifdb_dfm_base_job`, the CarePlan
  job and the sensors that started them.
- The FHIR ServiceRequest load from IFDB creates the missing patients from the archive.
  It skips a request that it cannot resolve, and the nightly run continues.
- The DSO sync frees the cached query plans when it creates the linked server to staging
  again, and then reads all result sets.
- The migration `20260903_01_reset_vareudlevering_checkpoints.sql` is now
  `20260903_02_reset_vareudlevering_checkpoints.sql`, because a new migration takes the
  first rank of that date. A database that applied 1.0.3 runs the reset again. The reset
  is idempotent, but the next run loads the ILS history of `fct.Vareudlevering` again.

### Removed

- The legacy IFDB CarePlan job, the DFM base-job sensors and the CarePlan categories
  without a producer (only `alle_markoerer` stays).

## [1.0.3] - 2026-10-13

### Added

- Agreement steering bridge `bridge.AftaleLager` from ILS. It tells which hospitals and
  storage locations can buy on an agreement.

### Changed

- **Breaking:** `dim.Aftale` changes from SCD type 2 to type 1. The history columns
  `dw_valid_from` and `dw_valid_to` and the column `dw_is_deleted` are removed. The
  primary key is `dw_ek_Aftale`. Expired and deleted agreements stay as rows. The new
  column `alle_maa_benytte` comes from ILS.
- **Breaking:** `fct.AftaleVarePris` changes its grain. The old grain was one row for
  each price version of an agreement line. The new grain is one row for each price
  version, or for each agreement line without a price, and for each supplier item
  number. The columns `kreditorvarenummer1` to `kreditorvarenummer3` are removed. The
  new columns are `kilder` and `har_prisversion`. `dw_valid_to` is now the start of the
  next price version of the agreement line.
- **Breaking:** `dim.Dato` renames `kvartals_startdato` to `kvartal_startdato` and
  `kvartals_slutdato` to `kvartal_slutdato`.
- `dim.Leverandoervare` and `bridge.LeverandoervareILSVare` also load the alternative
  supplier item numbers from ILS.
- `fct.Vareudlevering`, `fct.Lagerbeholdning` and `fct.AfdelingLagerbeholdning` find
  more storage locations and requesters. A row without a storage location or a
  requester links to its hospital. A migration resets the load checkpoints, so the next
  run loads the ILS history again.
- The daily `dim.Dato` schedule starts automatically in a deployed environment.

## [1.0.2] - 2026-10-07

### Added

- New source system: SDS DRG (somatic and psychiatric DRG deliveries).
- New source system: HAIBA.
- DRG contact fact `fct.DRGKontakt` from SDS DRG, with `dim.DRGKontaktEgenskaber` and
  `dim.DRGKontaktKlassifikation`.
- DRG diagnoses `dim.DRGDiagnose` from SDS DRG, with the group bridge
  `bridge.DRGDiagnoseGruppe`.
- DRG procedures `dim.DRGProcedure` from SDS DRG, with the group bridge
  `bridge.DRGProcedureGruppe`.
- HAIBA infection aggregates `dm.HAIBA_AggInfektion` and orthopaedic infection
  aggregates `dm.HAIBA_AggOrtopaedi`, each with its `Egenskaber` table.
- HAIBA infection cases `dm.HAIBA_CasesInfektion` and surgical site infection cases
  `dm.HAIBA_CasesSSI`, each with its `Egenskaber` table.
- FHIR DocumentReference resource from IFDB (discharge summaries and discharge
  reports), with `fhir.DocumentReference_Recipient`. The DSO sync now loads both tables.
- Data quality checks for the HAIBA tables, with new freshness and row-parity checks.
- Daily disk-space monitoring for the DSA and DSO databases.

### Changed

- **Breaking:** `dim.Organisation` renames the column `parent_kode` to `kode_parent`.
  The new column `fhir_Organization_id` holds the FHIR Organization id.
- `dim.Vareudlevering` gets more data from ILS: project name, storage location,
  dispatch number and stock item type.
- `fhir.Condition` also loads diagnoses from IFDB activity results. New columns:
  `episode_of_care_id` and `lpr3_ignored`.
- `fhir.Procedure` and `fhir.Procedure_tillaegskode` also load procedures and
  supplementary codes from IFDB activity results. `fhir.Procedure` gets sub-operations,
  knife-time columns and `lpr3_ignored`.
- `fhir.Observation` contains only curated SFI measurements. Decimal values are in
  `value_quantity`.

## [1.0.1] - 2026-10-05

### Added

- GitHub CI (lint, unit tests with coverage, definitions validate, mypy, pip-audit,
  SPDX headers), CodeQL, OpenSSF Scorecard, dependency review and gitleaks workflows.
- Issue forms, pull request template and CODEOWNERS.
- Devcontainer with SQL Server, Oracle, PostgreSQL and Aidbox (FHIR).
- Pre-commit hooks for secrets and PII (gitleaks) and SPDX license headers.
- Data quality assessment (`etl/dqa/`).
- DCO sign-off check for pull requests.
- CI job that builds the code-server Docker images.
- Release-note categories (`.github/release.yml`), `CHANGELOG.md` and `.editorconfig`.

### Changed

- The application package moved from `dagster_etl/` to `etl/`.
- Jupyter moved from a runtime dependency to the optional `notebooks` extra.
- Ruff replaces flake8 as the only linter. Bandit now blocks high-severity findings.
- `dagster definitions validate` is now a required CI check.
- CODEOWNERS points to `@enversion-journl/developers`.
- The code-server base image no longer installs the Microsoft ODBC driver. It installs
  only `libltdl7` and `libgssapi-krb5-2`, which `mssql-python` needs.

## [1.0.0] - 2026-06-30

### Added

- First public release.

[Unreleased]: https://github.com/enversion-journl/healthpipe/compare/v1.3.3...HEAD
[1.3.3]: https://github.com/enversion-journl/healthpipe/compare/v1.3.2...v1.3.3
[1.3.2]: https://github.com/enversion-journl/healthpipe/compare/v1.3.1...v1.3.2
[1.3.1]: https://github.com/enversion-journl/healthpipe/compare/v1.3.0...v1.3.1
[1.3.0]: https://github.com/enversion-journl/healthpipe/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/enversion-journl/healthpipe/compare/v1.1.1...v1.2.0
[1.1.1]: https://github.com/enversion-journl/healthpipe/compare/v1.1.0...v1.1.1
[1.1.0]: https://github.com/enversion-journl/healthpipe/compare/v1.0.8...v1.1.0
[1.0.8]: https://github.com/enversion-journl/healthpipe/compare/v1.0.7...v1.0.8
[1.0.7]: https://github.com/enversion-journl/healthpipe/compare/v1.0.6...v1.0.7
[1.0.6]: https://github.com/enversion-journl/healthpipe/compare/v1.0.5...v1.0.6
[1.0.5]: https://github.com/enversion-journl/healthpipe/compare/v1.0.4...v1.0.5
[1.0.4]: https://github.com/enversion-journl/healthpipe/compare/v1.0.3...v1.0.4
[1.0.3]: https://github.com/enversion-journl/healthpipe/compare/v1.0.2...v1.0.3
[1.0.2]: https://github.com/enversion-journl/healthpipe/compare/v1.0.1...v1.0.2
[1.0.1]: https://github.com/enversion-journl/healthpipe/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/enversion-journl/healthpipe/releases/tag/v1.0.0
