#!/usr/bin/env python3

# SPDX-FileCopyrightText: 2026 Enversion Journl ApS
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This file is part of Healthpipe. See the LICENSE file in the project
# root for the full AGPL-3.0 license text.

"""
Indlæs HealthPipe AD-gruppedata fra JSONL til sec.RolleDomaene, sec.RBOrganisation,
sec.ADGruppe, sec.ADGruppeMedlem og de historiserede tabeller sec.RolleDomaeneHistorik og
sec.SORTildelingHistorik.

Formål
------
Læser JSONL-output fra ``export_healthpipe_ad_groups.py`` og genindlæser
sec-tabellerne fuldt pr. kørsel (så brugere der er forsvundet fra AD-grupperne
ikke længere har en (stale) række):

- ``sec.RolleDomaene``    — bruger → domæne + rolle + populationsansvar.
  TRUNCATE+INSERT.
- ``sec.RBOrganisation``  — bruger → SOR-organisation; hver tildelt SOR-kode
  udpakkes til sig selv + alle underliggende koder via
  ``codesystem.SORHierarchy`` inden joinet til ``dim.Organisation``.
  Indlæses via SWAP (se nedenfor) — den levende tabel trunkeres ALDRIG.
- ``sec.ADGruppe`` og ``sec.ADGruppeMedlem`` — alle grupper under HealthPipe-OU'en og
  deres opløste brugere. TRUNCATE+INSERT af begge i én transaktion.
- ``sec.RolleDomaeneHistorik`` — historikken for ``sec.RolleDomaene``.
- ``sec.SORTildelingHistorik`` — bruger → direkte tildelt SOR-kode, før
  hierarki-udpakningen.

De to sidste er historiseret med ``dw_valid_from``/``dw_valid_to`` og
``dw_run_id_from``/``dw_run_id_to``. En ændring lukker den åbne række og
indsætter en ny; en nøgle, der ikke længere er i udtrækket, får sin åbne række
lukket.

Fejlede et medlemsopslag i udtrækket, afbrydes indlæsningen, før en tabel
ændres (exit 5).

``bruger`` gemmes som bart sAMAccountName (fx ``vah5ep``, uden
domænepræfiks); DPA-funktionerne stripper selv domænet fra ``SUSER_SNAME()``.

Swap-load af sec.RBOrganisation
-------------------------------
For at minimere nedetid roteres indholdet gennem tre permanente, strukturelt
identiske tabeller (metadata-only ``ALTER TABLE ... SWITCH`` i én transaktion):

1. ``sec.RBOrganisation_New`` trunkeres og fyldes (udpakning + dim-join + dedup).
2. Rækkeantal + distinkte brugere for gammel (levende) og ny tabel logges til
   ``sec.RBOrganisationLoadLog`` — også når guarden blokerer, så en operatør
   kan godkende loadet med dets ``LoadLogId``.
3. ``sec.RBOrganisation_Old`` trunkeres; levende → _Old; _New → levende.

Forrige generation står altid i ``sec.RBOrganisation_Old``.

Workflow
--------
::

    # 1. Eksportér AD-data til JSONL
    python infrastructure/security/export_healthpipe_ad_groups.py

    # 2. Indlæs JSONL i MSSQL. Brug kun filer fra en ny eksport: ældre filer
    #    skriver gamle værdier ind i historiktabellerne.
    python infrastructure/security/load_healthpipe_ad_to_mssql.py

    # Dry-run (viser data og SQL uden at eksekvere)
    python infrastructure/security/load_healthpipe_ad_to_mssql.py --dry-run

Miljøvariabler
--------------
Databaseforbindelse (fra ``.env``) — skriver til STAGING (sandhedskilden); den
nattlige Dagster-sync (dso_sync_security) propagerer staging→DSO:

- ``MSSQL_TARGET_STAGING_HOST``     (default: ``mssql``)
- ``MSSQL_TARGET_STAGING_PORT``     (default: ``1433``)
- ``MSSQL_TARGET_STAGING_USER``     / ``MSSQL_TARGET_STAGING_PASSWORD``
- ``MSSQL_TARGET_STAGING_DB``       (default: ``staging``)

Input-filer:

- ``LDAP_HP_OUTPUT_ROLE_JSONL``   → ``healthpipe_roller.jsonl``
- ``LDAP_HP_OUTPUT_JSONL``        → ``healthpipe_grupper.jsonl``
- ``LDAP_HP_OUTPUT_FEJLEDE_OPSLAG_JSONL`` → ``healthpipe_fejlede_opslag.jsonl`` (skal findes)
- ``LDAP_HP_OUTPUT_GRUPPER_JSONL`` → ``healthpipe_ad_grupper.jsonl`` (skal findes)

Størrelses-guard
-----------------------------
Et fejlbehæftet eller ufuldstændigt AD-udtræk må ikke stille og roligt tømme
sikkerhedsdata. For ``sec.RolleDomaene`` og ``sec.RBOrganisation`` valideres
antallet af nye rækker mod det eksisterende antal, FØR indholdet udskiftes:

- ``AD_LOAD_MIN_COUNT_RATIO`` (default: ``0.8``) — udtrækket skal mindst
  udgøre denne andel af det nuværende antal rækker. Skal være et tal over 0
  og højst 1; ugyldig værdi giver exit 2. Guard'en springes over når tabellen er
  tom (bootstrap/første load).
- ``AD_LOAD_MAX_REMOVED_GRANTS_RATIO`` (default: ``0.2``) — kun
  ``sec.RBOrganisation``: højst denne andel af de nuværende RB-tildelinger
  (bruger, organisation) må forsvinde efter hierarki-udpakning.
- ``AD_LOAD_MAX_LOST_USERS_RATIO`` (default: ``0.1``) — kun
  ``sec.RBOrganisation``: højst denne andel af de nuværende brugere må miste
  alle RB-tildelinger; én bruger må altid forsvinde. Den undtagelse gælder ikke
  grænsen for RB-tildelinger.

De to sidste fanger et udtræk med samme antal rækker, men andre
RB-tildelinger, også når årsagen er en ændring i ``codesystem.SORHierarchy``.
Samme regler for ugyldige værdier og tom tabel gælder. Fejlbeskeden nævner
hver overskredet grænse og dens miljøvariabel.

For ``sec.RBOrganisation`` valideres det FAKTISK indsatte antal i
``sec.RBOrganisation_New`` (efter hierarki-udpakning, dim.Organisation-join og
dedup), så et kollapset dim-join også fanges. Blokerer guarden, forbliver den
levende tabel urørt (swap springes over, exit 3).

Fejlbeskeden forklarer, hvordan en operatør godkender loadet: en ny kørsel af hele
``security_daily_job`` med run config ``godkend_load_log_id`` (``sec.RBOrganisation``)
eller ``godkend_rolledomaene_raekker`` (``sec.RolleDomaene``) på ``populate_security``.
CLI'en har ingen godkendelse.

The size guard does NOT cover the hierarchy: at bootstrap the table is empty so the
guard is skipped, and a stale hierarchy hardly moves the row count enough to
trip the ratio. An empty hierarchy therefore fails separately (exit 4);
freshness is enforced by ``deps`` on ``cs_sor``.

Testbrugere (seed-data)
-----------------------
- ``SECURITY_SEED_ENABLED`` (default: slået fra) — ``true`` lægger de faste
  testbrugere fra ``security_seed.py`` ind sammen med AD-rækkerne i
  ``sec.RolleDomaene`` og ``sec.RBOrganisation``, så de overlever
  genindlæsningen. De historiseres ikke. Afvises i et miljø, der ligner prod,
  og ved ukendt værdi (exit 2). Findes en testbruger også i AD-udtrækket,
  fejler indlæsningen (exit 1).

Er AD-udtrækket for en tabel tomt, springes den over som før, og seed-rækkerne
fra forrige indlæsning står urørt.

Exit codes
----------
- **0** — indlæsning gennemført
- **1** — databasefejl
- **2** — manglende eller ugyldig konfiguration, eller manglende input-filer
- **3** — udtrækket er væsentligt mindre end sidste load, eller for mange
  tildelinger eller brugere forsvinder; den ramte tabel er ikke ændret (en
  tidligere tabel i kørslen kan dog allerede være genindlæst)
- **4** — ``codesystem.SORHierarchy`` is empty; run ``cs_sor`` first
- **5** — et medlemsopslag i AD fejlede; ingen tabel er ændret
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

# Shared with the other SOR modules — one implementation of the expansion.
from DSA.ConceptMap.utils import find_all_descendants, rows_to_hierarchy_dict
from infrastructure.security import security_seed
from utils.sql.write_timestamp import WRITE_TIMESTAMP_UTC


def _load_dotenv_repo_root() -> None:
    # infrastructure/security/<this file> -> repo root is 4 parents up.
    project_root = Path(__file__).resolve().parent.parent.parent.parent
    for env_file in (
        project_root / ".env",
        project_root / "tests" / "config" / "test.env",
    ):
        if env_file.is_file():
            load_dotenv(env_file, override=True)
            return
    load_dotenv(override=True)


def _strip_bruger_domain(bruger: str) -> str:
    """Bart sAMAccountName: alt til og med sidste backslash fjernes."""
    return bruger.rsplit("\\", 1)[-1]


def _read_jsonl(path: Path) -> list[dict]:
    if not path.is_file():
        return []
    rows: list[dict] = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def _connect(host: str, port: int, database: str, user: str, password: str):
    import pymssql

    return pymssql.connect(
        server=host,
        port=port,  # type: ignore[arg-type]
        database=database,
        user=user,
        password=password,
        tds_version="7.3",
        autocommit=False,
    )


class ExtractTooSmallError(RuntimeError):
    """AD-udtrækket er for lille eller for forskelligt fra det eksisterende indhold."""


class EmptySorHierarchyError(RuntimeError):
    """codesystem.SORHierarchy is empty — expansion would silently under-grant."""


class FailedMemberLookupsError(RuntimeError):
    """Et medlemsopslag i AD fejlede, så udtrækket kan mangle brugere og roller."""


def _validate_no_failed_lookups(failed_lookups: list) -> None:
    """Afbryd indlæsningen, før en tabel ændres, når et medlemsopslag fejlede."""
    if failed_lookups:
        raise FailedMemberLookupsError(
            f"{len(failed_lookups)} medlemsopslag i AD fejlede. Ingen sec-tabel er ændret."
        )


def _approval_hint(field: str, value: int) -> str:
    """How an operator approves a blocked load through the run config of populate_security."""
    return (
        f"Godkend: start en ny kørsel af hele security_daily_job fra Launchpad med run config "
        f"ops.populate_security.config.{field}: {value}. Start ikke kun populate_security "
        f"(den genbruger et gemt AD-udtræk og synkroniserer ikke til DSO), og brug ikke "
        f"Re-execute (den genbruger den gamle run config)."
    )


def _validate_extract_size(
    table: str,
    existing_count: int,
    incoming_count: int,
    min_ratio: float,
    approved_rows: int | None = None,
) -> bool:
    """Guard mod at et for lille/ufuldstændigt udtræk tømmer måltabellen.

    Springes over når tabellen er tom (bootstrap), og når ``approved_rows`` er sat og
    udtrækket har mindst så mange rækker. Returnerer True, når godkendelsen sprang en
    blokering over. Skal kaldes FØR TRUNCATE.
    """
    if existing_count <= 0:
        return False
    if incoming_count < existing_count * min_ratio:
        if approved_rows is not None and incoming_count >= approved_rows:
            return True
        raise ExtractTooSmallError(
            f"{table}: udtræk er væsentligt mindre end sidste load "
            f"({incoming_count} nye vs {existing_count} eksisterende, "
            f"kræver mindst {min_ratio:.0%}, AD_LOAD_MIN_COUNT_RATIO). Tabellen er IKKE ændret. "
            + _approval_hint("godkend_rolledomaene_raekker", incoming_count)
        )
    return False


def _validate_rb_organisation_load(
    metrics: dict,
    min_ratio: float,
    max_removed_grants_ratio: float,
    max_lost_users_ratio: float,
) -> None:
    """Størrelses- og udskiftningsguard for sec.RBOrganisation; springes over ved bootstrap."""
    rows_old, users_old = metrics["rows_old"], metrics["users_old"]
    if rows_old <= 0:
        return
    breaches = []
    if metrics["rows_new"] < rows_old * min_ratio:
        breaches.append(
            f"{metrics['rows_new']} nye vs {rows_old} eksisterende rækker "
            f"(kræver mindst {min_ratio:.0%}, AD_LOAD_MIN_COUNT_RATIO)"
        )
    if metrics["removed_grants"] > rows_old * max_removed_grants_ratio:
        breaches.append(
            f"{metrics['removed_grants']} af {rows_old} RB-tildelinger forsvinder efter udpakning "
            f"(højst {max_removed_grants_ratio:.0%}, AD_LOAD_MAX_REMOVED_GRANTS_RATIO)"
        )
    if metrics["lost_users"] > max(1, users_old * max_lost_users_ratio):
        breaches.append(
            f"{metrics['lost_users']} af {users_old} brugere mister alle RB-tildelinger "
            f"(højst {max_lost_users_ratio:.0%}, AD_LOAD_MAX_LOST_USERS_RATIO)"
        )
    if breaches:
        raise ExtractTooSmallError(
            f"sec.RBOrganisation: {'; '.join(breaches)}. Tabellen er IKKE ændret."
        )


def _approval_rejection(newest: tuple | None, approved_id: int, metrics: dict) -> str | None:
    """Why ``approved_id`` cannot approve this load, or None when it can.

    ``newest`` is the newest LoadLog row: (LoadLogId, SwapUdfoert, RaekkerNy,
    TildelingerFjernet, BrugereMistet).
    """
    if newest is None or newest[0] != approved_id:
        nyeste = f" (nyeste er {newest[0]})" if newest else ""
        return f"den er ikke den nyeste load i sec.RBOrganisationLoadLog{nyeste}"
    _, swapped, rows_new, removed_grants, lost_users = newest
    if swapped:
        return "den load er allerede swappet ind"
    if removed_grants is None or lost_users is None:
        return "rækken mangler TildelingerFjernet og BrugereMistet"
    worse = []
    if metrics["rows_new"] < rows_new:
        worse.append(f"{metrics['rows_new']} rækker mod {rows_new}")
    if metrics["removed_grants"] > removed_grants:
        worse.append(f"{metrics['removed_grants']} forsvundne RB-tildelinger mod {removed_grants}")
    if metrics["lost_users"] > lost_users:
        worse.append(f"{metrics['lost_users']} brugere uden RB-tildelinger mod {lost_users}")
    if worse:
        return "det nye udtræk er værre end den godkendte load: " + ", ".join(worse)
    return None


_DEFAULT_MIN_COUNT_RATIO = 0.8
_DEFAULT_MAX_REMOVED_GRANTS_RATIO = 0.2
_DEFAULT_MAX_LOST_USERS_RATIO = 0.1


def _ratio_from_env(name: str, default: float) -> float:
    """Læs en andel i (0, 1] fra ``name``; en ugyldig værdi giver ValueError (fejler LUKKET)."""
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    message = f"{name} er ugyldig: {raw!r} (skal være et tal over 0 og højst 1, fx {default})"
    try:
        ratio = float(raw)
    except ValueError:
        raise ValueError(message) from None
    if not 0 < ratio <= 1:
        raise ValueError(message)
    return ratio


def _min_count_ratio() -> float:
    """Læs AD_LOAD_MIN_COUNT_RATIO (default 0.8)."""
    return _ratio_from_env("AD_LOAD_MIN_COUNT_RATIO", _DEFAULT_MIN_COUNT_RATIO)


def _max_removed_grants_ratio() -> float:
    """Læs AD_LOAD_MAX_REMOVED_GRANTS_RATIO (default 0.2)."""
    return _ratio_from_env("AD_LOAD_MAX_REMOVED_GRANTS_RATIO", _DEFAULT_MAX_REMOVED_GRANTS_RATIO)


def _max_lost_users_ratio() -> float:
    """Læs AD_LOAD_MAX_LOST_USERS_RATIO (default 0.1)."""
    return _ratio_from_env("AD_LOAD_MAX_LOST_USERS_RATIO", _DEFAULT_MAX_LOST_USERS_RATIO)


# ---------------------------------------------------------------------------
# sec.RolleDomaene — TRUNCATE+INSERT from roller JSONL
# ---------------------------------------------------------------------------

_TRUNCATE_ROLLE_DOMAENE_SQL = "TRUNCATE TABLE [sec].[RolleDomaene];"

_INSERT_ROLLE_DOMAENE_SQL = f"""
    INSERT INTO [sec].[RolleDomaene]
        ([bruger], [Sikkerhedsdomaene], [Rolle],
         [Populationsansvar], [dw_timestamp_update], [dw_is_deleted])
    SELECT [bruger], [Sikkerhedsdomaene], [Rolle],
           [Populationsansvar], {WRITE_TIMESTAMP_UTC}, 0
    FROM #SrcRolleDomaene;
"""


_ROLLE_PRIORITET = {"K": 0, "P": 1, "U": 2}


def _build_rolle_domaene_rows(
    rolle_rows: list[dict],
    warn: Callable[[str], None] = print,
) -> list[tuple[str, str, str, str]]:
    """Reduce rolle JSONL to one (bruger, Sikkerhedsdomaene, Rolle, Populationsansvar) per key.

    ``bruger`` gemmes som bart sAMAccountName (via ``_strip_bruger_domain``).

    Dublet-regler: ved flere roller for samme (bruger, Sikkerhedsdomaene) vinder
    K over P over U; ved P for flere sygehuse vælges det alfabetisk første. Begge
    dubletter sendes til ``warn``.
    """
    kandidater: dict[tuple[str, str], list[tuple[str, str, str, str]]] = {}
    for r in rolle_rows:
        bruger = _strip_bruger_domain(r["bruger"])
        rolle = r["rolle"]
        populationsansvar = r["populationsansvar"] if rolle == "P" else ""
        kandidater.setdefault((bruger.lower(), r["domain"].lower()), []).append(
            (bruger, r["domain"], rolle, populationsansvar)
        )

    rows: list[tuple[str, str, str, str]] = []
    for dubletter in kandidater.values():
        valgt = min(dubletter, key=lambda r: (_ROLLE_PRIORITET[r[2]], r[3]))
        bruger, domain, rolle, populationsansvar = valgt
        roller = sorted({r[2] for r in dubletter}, key=_ROLLE_PRIORITET.__getitem__)
        if len(roller) > 1:
            warn(f"{bruger} har flere roller i {domain} ({', '.join(roller)}); {rolle} er valgt")
        fravalgte = sorted({r[3] for r in dubletter if r[2] == "P"} - {populationsansvar})
        if rolle == "P" and fravalgte:
            warn(
                f"{bruger} har populationsansvar for flere sygehuse i {domain}; "
                f"{populationsansvar} er valgt, {', '.join(fravalgte)} er fravalgt"
            )
        rows.append(valgt)
    return rows


def _load_rolle_domaene(
    conn,
    rows: list[tuple[str, str, str, str]],
    dry_run: bool,
    min_ratio: float,
    approved_rows: int | None = None,
) -> tuple[int, bool]:
    """TRUNCATE+INSERT rows into sec.RolleDomaene (+ testbrugere when seeding).

    Returns the row count and whether ``approved_rows`` skipped a block of the size guard.
    """
    if not rows:
        # Fail-safe med vilje: et tomt udtræk må IKKE truncate'e tabellen —
        # forældede rækker overlever hellere end at sikkerhedsdata tømmes.
        print("  sec.RolleDomaene: ingen rækker at indlæse.")
        return 0, False

    if security_seed.seed_enabled():
        security_seed.assert_no_collision(bruger for bruger, _, _, _ in rows)
        seed_rows = security_seed.rolle_domaene_rows(domain for _, domain, _, _ in rows)
        rows = rows + seed_rows
        print(f"  sec.RolleDomaene: {len(seed_rows)} testbruger-rækker (seed) lagt til")

    if dry_run:
        print("  [DRY-RUN] sec.RolleDomaene")
        print(f"  Rækker: {len(rows)}")
        for bruger, domain, rolle, pop in rows[:10]:
            pop_label = f", Populationsansvar={pop}" if pop else ""
            print(f"    {bruger} → {domain} ({rolle}){pop_label}")
        if len(rows) > 10:
            print(f"    ... og {len(rows) - 10} flere")
        print("  TRUNCATE SQL:")
        print(_TRUNCATE_ROLLE_DOMAENE_SQL)
        print("  INSERT SQL:")
        print(_INSERT_ROLLE_DOMAENE_SQL)
        return 0, False

    cur = conn.cursor()

    cur.execute(
        """
        CREATE TABLE #SrcRolleDomaene (
            [bruger]             NVARCHAR(50)  COLLATE DATABASE_DEFAULT NOT NULL,
            [Sikkerhedsdomaene]  NVARCHAR(50)  COLLATE DATABASE_DEFAULT NOT NULL,
            [Rolle]              CHAR(1)       COLLATE DATABASE_DEFAULT NOT NULL,
            [Populationsansvar]  NVARCHAR(50)  COLLATE DATABASE_DEFAULT NOT NULL
        );
    """
    )

    for bruger, domain, rolle, pop in rows:
        cur.execute(
            "INSERT INTO #SrcRolleDomaene "
            "([bruger], [Sikkerhedsdomaene], [Rolle], [Populationsansvar]) "
            "VALUES (%s, %s, %s, %s)",
            (bruger, domain, rolle, pop),
        )

    # Guard'en ligger med vilje umiddelbart op ad TRUNCATE, i samme
    # transaktion, så det validerede count ikke kan drifte fra det der slettes.
    cur.execute("SELECT COUNT(*) FROM [sec].[RolleDomaene]")
    existing_count = cur.fetchone()[0]
    approved = _validate_extract_size(
        "sec.RolleDomaene", existing_count, len(rows), min_ratio, approved_rows
    )

    cur.execute(_TRUNCATE_ROLLE_DOMAENE_SQL)
    cur.execute(_INSERT_ROLLE_DOMAENE_SQL)
    inserted = cur.rowcount

    cur.execute("DROP TABLE #SrcRolleDomaene")
    conn.commit()

    print(f"  sec.RolleDomaene: {inserted} rækker indsat (truncate+insert)")
    return inserted, approved


# ---------------------------------------------------------------------------
# SOR-hierarki — udpakning af tildelte SOR-koder til alle underliggende koder
# ---------------------------------------------------------------------------

_FETCH_SOR_HIERARCHY_SQL = "SELECT [parent_code], [child_code] FROM [codesystem].[SORHierarchy];"


def _fetch_sor_hierarchy(conn) -> dict[str, list[str]]:
    """parent_code -> [child_code, ...] fra codesystem.SORHierarchy (staging).

    Raises ``EmptySorHierarchyError`` on an empty table: otherwise every grant
    silently collapses to the code itself (under-grants), and the guard does
    not catch it at bootstrap.
    """
    cur = conn.cursor()
    cur.execute(_FETCH_SOR_HIERARCHY_SQL)
    children = rows_to_hierarchy_dict(cur.fetchall())
    if not children:
        raise EmptySorHierarchyError(
            "codesystem.SORHierarchy is empty - run cs_sor before the security load."
        )
    return children


def _build_rb_organisation_rows(
    org_rows: list[dict],
    children: dict[str, list[str]],
) -> list[tuple[str, str]]:
    """(bruger, SOR_kode)-par til staging: domæne-strip, hierarki-udpakning, dedup.

    Hver tildelt SOR-kode udpakkes til sig selv + alle underliggende koder via
    ``find_all_descendants`` (giv_adgang_til_underorganisationer=False slår
    udpakning fra; manglende felt udpakker). Dedup på (bruger.lower(), kode);
    deterministisk output-orden.

    ``org_rows`` is one row per user x group, so the expansion is memoised per
    distinct code.
    """
    seen: set[tuple[str, str]] = set()
    rows: list[tuple[str, str]] = []
    expanded: dict[str, list[str]] = {}
    for r in org_rows:
        bruger = _strip_bruger_domain(r["bruger"])
        if r.get("giv_adgang_til_underorganisationer", True):
            granted = r["code_sor"]
            codes = expanded.get(granted)
            if codes is None:
                codes = sorted(find_all_descendants(granted, children))
                expanded[granted] = codes
        else:
            codes = [r["code_sor"]]
        for code in codes:
            key = (bruger.lower(), code)
            if key not in seen:
                seen.add(key)
                rows.append((bruger, code))
    return rows


_STAGE_RB_ORGANISATION_BATCH_SIZE = 500


def _stage_rb_organisation_rows(cur, rows: list[tuple[str, str]]) -> None:
    """Multi-row VALUES-batches ind i #SrcRBOrganisation (udpakning kan give mange rækker)."""
    for i in range(0, len(rows), _STAGE_RB_ORGANISATION_BATCH_SIZE):
        chunk = rows[i : i + _STAGE_RB_ORGANISATION_BATCH_SIZE]
        placeholders = ", ".join(["(%s, %s)"] * len(chunk))
        cur.execute(
            "INSERT INTO #SrcRBOrganisation ([bruger], [SOR_kode]) VALUES " + placeholders,
            tuple(v for row in chunk for v in row),
        )


# ---------------------------------------------------------------------------
# sec.RBOrganisation — swap-load (_New fyldes, roteres atomisk til levende)
# ---------------------------------------------------------------------------

_TRUNCATE_RB_ORGANISATION_NEW_SQL = "TRUNCATE TABLE [sec].[RBOrganisation_New];"

_INSERT_RB_ORGANISATION_NEW_SQL = f"""
    INSERT INTO [sec].[RBOrganisation_New]
        ([bruger], [DW_EK_RBOrganisation], [SOR_kode], [dw_timestamp_update])
    SELECT [bruger], [DW_EK_RBOrganisation], [SOR_kode], {WRITE_TIMESTAMP_UTC}
    FROM (
        SELECT
            src.[bruger],
            org.[dw_ek_Organisation] AS [DW_EK_RBOrganisation],
            src.[SOR_kode],
            ROW_NUMBER() OVER (
                PARTITION BY src.[bruger], org.[dw_ek_Organisation]
                ORDER BY src.[SOR_kode]
            ) AS rn
        FROM #SrcRBOrganisation AS src
        INNER JOIN [dim].[Organisation] AS org
            ON org.[kode] = src.[SOR_kode]
    ) AS d
    WHERE d.rn = 1;
"""

# Metadata-only rotation i én transaktion: læsere ser enten gammelt eller nyt
# indhold — aldrig en tom/halvfyldt tabel. Forrige generation står i _Old.
# NB: staging only. The DSO sync is truncate_insert — see sikkerhedsmodel.md.
_SWAP_RB_ORGANISATION_SQL = """
    TRUNCATE TABLE [sec].[RBOrganisation_Old];
    ALTER TABLE [sec].[RBOrganisation] SWITCH TO [sec].[RBOrganisation_Old];
    ALTER TABLE [sec].[RBOrganisation_New] SWITCH TO [sec].[RBOrganisation];
"""

_COUNT_RB_ORGANISATION_LIVE_SQL = (
    "SELECT COUNT(*), COUNT(DISTINCT [bruger]) FROM [sec].[RBOrganisation];"
)

_COUNT_RB_ORGANISATION_NEW_SQL = (
    "SELECT COUNT(*), COUNT(DISTINCT [bruger]) FROM [sec].[RBOrganisation_New];"
)

_COUNT_RB_ORGANISATION_CHURN_SQL = """
    SELECT
        (SELECT COUNT(*)
         FROM [sec].[RBOrganisation] AS o
         WHERE NOT EXISTS (
             SELECT 1 FROM [sec].[RBOrganisation_New] AS n
             WHERE n.[bruger] = o.[bruger]
               AND n.[DW_EK_RBOrganisation] = o.[DW_EK_RBOrganisation]
         )),
        (SELECT COUNT(DISTINCT o.[bruger])
         FROM [sec].[RBOrganisation] AS o
         WHERE NOT EXISTS (
             SELECT 1 FROM [sec].[RBOrganisation_New] AS n WHERE n.[bruger] = o.[bruger]
         ));
"""

_INSERT_RB_ORGANISATION_LOAD_LOG_SQL = (
    "INSERT INTO [sec].[RBOrganisationLoadLog] "
    "([RaekkerGammel], [RaekkerNy], [BrugereGammel], [BrugereNy], [SwapUdfoert], "
    "[TildelingerFjernet], [BrugereMistet], [DagsterRunId], [GodkendtLoadLogId]) "
    "OUTPUT INSERTED.[LoadLogId] "
    "VALUES (%d, %d, %d, %d, %d, %d, %d, %s, %s)"
)

_SELECT_NEWEST_RB_ORGANISATION_LOAD_LOG_SQL = (
    "SELECT TOP (1) [LoadLogId], [SwapUdfoert], [RaekkerNy], [TildelingerFjernet], "
    "[BrugereMistet] FROM [sec].[RBOrganisationLoadLog] ORDER BY [LoadLogId] DESC;"
)


def _load_rb_organisation(
    conn,
    org_rows: list[dict],
    dry_run: bool,
    min_ratio: float,
    max_removed_grants_ratio: float,
    max_lost_users_ratio: float,
    run_id: str | None = None,
    approved_load_log_id: int | None = None,
) -> dict:
    """Swap-load af sec.RBOrganisation. Returnerer load-metrikker.

    ``bruger`` gemmes som bart sAMAccountName. Hver tildelt SOR-kode udpakkes
    til sig selv + alle underliggende koder via ``codesystem.SORHierarchy``
    (``giv_adgang_til_underorganisationer=False`` slår udpakning fra). Dedup
    happens in two steps: Python-side on (bruger, SOR_kode) after expansion,
    and again in SQL on the business key (bruger, DW_EK_RBOrganisation) AFTER
    the dim.Organisation join — because overlapping SOR-hierarki grants fan out
    to the same organisation ("Fjern dupletter efter udpakning af hierarki").

    Rækker indsættes i ``sec.RBOrganisation_New``; gammel/ny-metrikker logges
    til ``sec.RBOrganisationLoadLog`` (også når guarden blokerer), og indholdet
    roteres derefter atomisk. Den levende tabel trunkeres aldrig.

    ``approved_load_log_id`` godkender en blokeret load: guarden swapper alligevel, når
    id'et er den nyeste, ikke-swappede række i loggen, og det nye udtræk ikke er værre.
    """
    metrics = {
        "inserted": 0,
        "rows_old": 0,
        "rows_new": 0,
        "users_old": 0,
        "users_new": 0,
        "removed_grants": 0,
        "lost_users": 0,
        "swapped": False,
        "approved_load_log_id": None,
    }

    if not org_rows:
        # Fail-safe med vilje: et tomt udtræk må IKKE udskifte indholdet —
        # forældede rækker overlever hellere end at sikkerhedsdata tømmes.
        print("  sec.RBOrganisation: ingen rækker at indlæse.")
        return metrics

    if security_seed.seed_enabled():
        security_seed.assert_no_collision(_strip_bruger_domain(r["bruger"]) for r in org_rows)
        seed_rows = security_seed.rb_organisation_rows()
        org_rows = org_rows + seed_rows
        print(f"  sec.RBOrganisation: {len(seed_rows)} testbruger-tildelinger (seed) lagt til")

    if dry_run:
        # Hierarki-udpakning kræver DB-opslag (codesystem.SORHierarchy) og
        # vises derfor ikke i dry-run; kun de tildelte par vises.
        rows = _build_rb_organisation_rows(org_rows, {})
        print("  [DRY-RUN] sec.RBOrganisation")
        print(f"  Rækker før hierarki-udpakning (udpakning kræver DB-opslag): {len(rows)}")
        for bruger, code in rows[:10]:
            print(f"    {bruger} → SOR {code}")
        if len(rows) > 10:
            print(f"    ... og {len(rows) - 10} flere")
        print("  INSERT SQL (join til dim.Organisation + dedup efter hierarki-udpakning):")
        print(_INSERT_RB_ORGANISATION_NEW_SQL)
        print("  SWAP SQL:")
        print(_SWAP_RB_ORGANISATION_SQL)
        return metrics

    children = _fetch_sor_hierarchy(conn)
    rows = _build_rb_organisation_rows(org_rows, children)

    cur = conn.cursor()

    cur.execute(_TRUNCATE_RB_ORGANISATION_NEW_SQL)
    cur.execute(
        """
        CREATE TABLE #SrcRBOrganisation (
            [bruger]    NVARCHAR(50)  COLLATE DATABASE_DEFAULT NOT NULL,
            [SOR_kode]  VARCHAR(50)   COLLATE DATABASE_DEFAULT NOT NULL
        );
    """
    )
    _stage_rb_organisation_rows(cur, rows)
    cur.execute(_INSERT_RB_ORGANISATION_NEW_SQL)
    metrics["inserted"] = cur.rowcount
    cur.execute("DROP TABLE #SrcRBOrganisation")

    cur.execute(_COUNT_RB_ORGANISATION_LIVE_SQL)
    metrics["rows_old"], metrics["users_old"] = cur.fetchone()
    cur.execute(_COUNT_RB_ORGANISATION_NEW_SQL)
    metrics["rows_new"], metrics["users_new"] = cur.fetchone()
    cur.execute(_COUNT_RB_ORGANISATION_CHURN_SQL)
    metrics["removed_grants"], metrics["lost_users"] = cur.fetchone()

    def _log(swapped: bool) -> int:
        cur.execute(
            _INSERT_RB_ORGANISATION_LOAD_LOG_SQL,
            (
                metrics["rows_old"],
                metrics["rows_new"],
                metrics["users_old"],
                metrics["users_new"],
                1 if swapped else 0,
                metrics["removed_grants"],
                metrics["lost_users"],
                run_id,
                metrics["approved_load_log_id"],
            ),
        )
        return cur.fetchone()[0]

    try:
        _validate_rb_organisation_load(
            metrics, min_ratio, max_removed_grants_ratio, max_lost_users_ratio
        )
    except ExtractTooSmallError as e:
        rejection = None
        if approved_load_log_id is not None:
            cur.execute(_SELECT_NEWEST_RB_ORGANISATION_LOAD_LOG_SQL)
            rejection = _approval_rejection(cur.fetchone(), approved_load_log_id, metrics)
        if approved_load_log_id is None or rejection:
            load_log_id = _log(swapped=False)
            conn.commit()
            afvist = (
                f" Godkendelsen af LoadLogId {approved_load_log_id} gælder ikke: {rejection}."
                if rejection
                else ""
            )
            raise ExtractTooSmallError(
                f"{e}{afvist} {_approval_hint('godkend_load_log_id', load_log_id)}"
            ) from None
        metrics["approved_load_log_id"] = approved_load_log_id

    cur.execute(_SWAP_RB_ORGANISATION_SQL)
    metrics["swapped"] = True
    _log(swapped=True)
    conn.commit()

    print(
        f"  sec.RBOrganisation: {metrics['rows_new']} rækker swappet ind "
        f"(før: {metrics['rows_old']} rækker/{metrics['users_old']} brugere, "
        f"efter: {metrics['rows_new']} rækker/{metrics['users_new']} brugere; "
        f"forrige generation i sec.RBOrganisation_Old)"
    )
    return metrics


# ---------------------------------------------------------------------------
# Historised sec tables — close changed rows, insert new open rows
# ---------------------------------------------------------------------------

_OPEN_VALID_TO = "9999-12-31 23:59:59"

_STAGE_HISTORIK_BATCH_SIZE = 500


@dataclass(frozen=True)
class _HistorikTabel:
    """A historised sec table: business key and tracked value columns with their SQL types."""

    name: str
    keys: tuple[tuple[str, str], ...]
    values: tuple[tuple[str, str], ...]


_ROLLE_DOMAENE_HISTORIK = _HistorikTabel(
    "RolleDomaeneHistorik",
    keys=(("bruger", "NVARCHAR(50)"), ("Sikkerhedsdomaene", "NVARCHAR(50)")),
    values=(("Rolle", "CHAR(1)"), ("Populationsansvar", "NVARCHAR(50)")),
)
_SOR_TILDELING_HISTORIK = _HistorikTabel(
    "SORTildelingHistorik",
    keys=(("bruger", "NVARCHAR(50)"), ("SOR_kode", "VARCHAR(50)")),
    values=(),
)


def _is_text(sql_type: str) -> bool:
    return sql_type.startswith(("NVARCHAR", "VARCHAR", "CHAR"))


def _historik_sql(tabel: _HistorikTabel) -> dict[str, str]:
    """CREATE/stage/count/close/insert statements for ``tabel`` over the temp table #SrcHistorik."""
    columns = tabel.keys + tabel.values
    column_list = ", ".join(f"[{c}]" for c, _ in columns)
    key_list = ", ".join(f"[{c}]" for c, _ in tabel.keys)
    # The target columns do not always use the database default collation.
    key_match = " AND ".join(
        f"s.[{c}]{' COLLATE DATABASE_DEFAULT' if _is_text(t) else ''}"
        f" = t.[{c}]{' COLLATE DATABASE_DEFAULT' if _is_text(t) else ''}"
        for c, t in tabel.keys
    )

    def binary(alias: str, column: str, sql_type: str) -> str:
        expression = f"{alias}.[{column}]"
        return f"{expression} COLLATE Latin1_General_BIN2" if _is_text(sql_type) else expression

    same_values = (
        "\n            AND EXISTS (SELECT "
        + ", ".join(binary("s", c, t) for c, t in tabel.values)
        + " INTERSECT SELECT "
        + ", ".join(binary("t", c, t) for c, t in tabel.values)
        + ")"
        if tabel.values
        else ""
    )
    temp_columns = ", ".join(
        f"[{c}] {t}"
        + (" COLLATE DATABASE_DEFAULT" if _is_text(t) else "")
        + (" NOT NULL" if (c, t) in tabel.keys else " NULL")
        for c, t in columns
    )
    return {
        "create": f"CREATE TABLE #SrcHistorik ({temp_columns}, PRIMARY KEY ({key_list}));",
        "stage": f"INSERT INTO #SrcHistorik ({column_list}) VALUES ",
        "count": (
            f"SELECT COUNT(*) FROM [sec].[{tabel.name}] WHERE [dw_valid_to] = '{_OPEN_VALID_TO}';"
        ),
        "close": f"""
    UPDATE t
    SET t.[dw_valid_to] = %(nu)s, t.[dw_run_id_to] = %(run_id)s, t.[dw_timestamp_update] = %(nu)s
    FROM [sec].[{tabel.name}] AS t
    WHERE t.[dw_valid_to] = '{_OPEN_VALID_TO}'
      AND NOT EXISTS (
          SELECT 1
          FROM #SrcHistorik AS s
          WHERE {key_match}{same_values}
      );
""",
        "insert": f"""
    INSERT INTO [sec].[{tabel.name}]
        ({column_list}, [dw_valid_from], [dw_run_id_from], [dw_timestamp_insert], [dw_timestamp_update])
    SELECT {", ".join(f"s.[{c}]" for c, _ in columns)}, %(nu)s, %(run_id)s, %(nu)s, %(nu)s
    FROM #SrcHistorik AS s
    WHERE NOT EXISTS (
        SELECT 1
        FROM [sec].[{tabel.name}] AS t
        WHERE {key_match}
          AND t.[dw_valid_to] = '{_OPEN_VALID_TO}'
    );
""",
    }


def _build_sor_tildeling_rows(org_rows: list[dict]) -> list[tuple[str, str]]:
    """(bruger, SOR_kode) per direct grant, before expansion; first row per user and code wins."""
    chosen: dict[tuple[str, str], tuple[str, str]] = {}
    for r in org_rows:
        bruger = _strip_bruger_domain(r["bruger"])
        chosen.setdefault((bruger.lower(), r["code_sor"]), (bruger, r["code_sor"]))
    return list(chosen.values())


def _load_historik(
    conn,
    tabel: _HistorikTabel,
    rows: list[tuple],
    *,
    run_id: str,
    dry_run: bool,
) -> dict:
    """Historise ``rows`` in sec.<tabel>. Returns open_before/closed/inserted row counts."""
    metrics = {"open_before": 0, "closed": 0, "inserted": 0}
    label = f"sec.{tabel.name}"
    sql = _historik_sql(tabel)

    if not rows:
        # Fail-safe med vilje: et tomt udtræk må IKKE lukke alle åbne rækker.
        print(f"  {label}: ingen rækker at indlæse.")
        return metrics

    if dry_run:
        print(f"  [DRY-RUN] {label}")
        print(f"  Rækker: {len(rows)}")
        for row in rows[:10]:
            print(f"    {row}")
        if len(rows) > 10:
            print(f"    ... og {len(rows) - 10} flere")
        print("  CLOSE SQL:")
        print(sql["close"])
        print("  INSERT SQL:")
        print(sql["insert"])
        return metrics

    cur = conn.cursor()
    cur.execute(sql["create"])
    row_placeholder = "(" + ", ".join(["%s"] * (len(tabel.keys) + len(tabel.values))) + ")"
    for i in range(0, len(rows), _STAGE_HISTORIK_BATCH_SIZE):
        chunk = rows[i : i + _STAGE_HISTORIK_BATCH_SIZE]
        cur.execute(
            sql["stage"] + ", ".join([row_placeholder] * len(chunk)),
            tuple(v for row in chunk for v in row),
        )

    cur.execute(sql["count"])
    metrics["open_before"] = cur.fetchone()[0]

    # One timestamp for both statements, so a closed row and its successor meet
    # without a gap.
    cur.execute("SELECT CAST(SYSUTCDATETIME() AS DATETIME2(0));")
    params = {"nu": cur.fetchone()[0], "run_id": run_id}
    cur.execute(sql["close"], params)
    metrics["closed"] = cur.rowcount
    cur.execute(sql["insert"], params)
    metrics["inserted"] = cur.rowcount

    cur.execute("DROP TABLE #SrcHistorik")
    conn.commit()

    print(
        f"  {label}: {metrics['closed']} rækker lukket, "
        f"{metrics['inserted']} rækker indsat (før: {metrics['open_before']} åbne)"
    )
    return metrics


# ---------------------------------------------------------------------------
# sec.ADGruppe / sec.ADGruppeMedlem — TRUNCATE+INSERT from grupper
# ---------------------------------------------------------------------------

_AD_GRUPPE_COLUMNS = (
    ("gruppe", "NVARCHAR(256) COLLATE DATABASE_DEFAULT NOT NULL"),
    ("gruppe_dn", "NVARCHAR(1024) COLLATE DATABASE_DEFAULT NOT NULL"),
    ("gruppetype", "NVARCHAR(20) COLLATE DATABASE_DEFAULT NOT NULL"),
    ("Sikkerhedsdomaene", "NVARCHAR(50) COLLATE DATABASE_DEFAULT NULL"),
    ("Rolle", "CHAR(1) COLLATE DATABASE_DEFAULT NULL"),
    ("Populationsansvar", "NVARCHAR(50) COLLATE DATABASE_DEFAULT NULL"),
    ("SOR_kode", "NVARCHAR(25) COLLATE DATABASE_DEFAULT NULL"),
    ("antal_brugere", "INT NOT NULL"),
)
_AD_GRUPPE_MEDLEM_COLUMNS = (
    ("gruppe", "NVARCHAR(256) COLLATE DATABASE_DEFAULT NOT NULL"),
    ("bruger", "NVARCHAR(50) COLLATE DATABASE_DEFAULT NOT NULL"),
    ("medlem_via", "NVARCHAR(256) COLLATE DATABASE_DEFAULT NOT NULL"),
)
_AD_GRUPPE_TABLES = (
    ("ADGruppe", _AD_GRUPPE_COLUMNS),
    ("ADGruppeMedlem", _AD_GRUPPE_MEDLEM_COLUMNS),
)

_STAGE_AD_GRUPPE_BATCH_SIZE = 500


def _build_ad_gruppe_rows(grupper: list[dict]) -> tuple[list[tuple], list[tuple[str, str, str]]]:
    """Rows for sec.ADGruppe and sec.ADGruppeMedlem; one path per user: direct, then alphabetical."""
    gruppe_rows: list[tuple] = []
    medlem_rows: list[tuple[str, str, str]] = []
    for g in grupper:
        kandidater: dict[str, list[tuple[str, str]]] = {}
        for m in g["medlemmer"]:
            bruger = _strip_bruger_domain(m["bruger"])
            kandidater.setdefault(bruger.lower(), []).append((bruger, m["medlem_via"]))
        for veje in kandidater.values():
            bruger, via = min(veje, key=lambda v: (v[1] != "", v[1].lower(), v[1], v[0]))
            medlem_rows.append((g["gruppe"], bruger, via))
        gruppe_rows.append(
            (
                g["gruppe"],
                g["gruppe_dn"],
                g["gruppetype"],
                g["Sikkerhedsdomaene"],
                g["Rolle"],
                g["Populationsansvar"],
                g["SOR_kode"],
                len(kandidater),
            )
        )
    return gruppe_rows, medlem_rows


def _load_ad_grupper(
    conn,
    gruppe_rows: list[tuple],
    medlem_rows: list[tuple[str, str, str]],
    dry_run: bool,
) -> dict[str, int]:
    """TRUNCATE+INSERT sec.ADGruppe and sec.ADGruppeMedlem in one transaction; inserted counts."""
    rows_by_table = {"ADGruppe": gruppe_rows, "ADGruppeMedlem": medlem_rows}
    inserted = {table: 0 for table in rows_by_table}

    if dry_run:
        for table, rows in rows_by_table.items():
            print(f"  [DRY-RUN] sec.{table}")
            print(f"  Rækker: {len(rows)}")
            for row in rows[:10]:
                print(f"    {row}")
            if len(rows) > 10:
                print(f"    ... og {len(rows) - 10} flere")
        return inserted

    if not gruppe_rows:
        raise RuntimeError("AD-udtrækket har ingen grupper under OU'en. Ingen sec-tabel er ændret.")

    cur = conn.cursor()
    for table, columns in _AD_GRUPPE_TABLES:
        column_list = ", ".join(f"[{c}]" for c, _ in columns)
        cur.execute(
            f"CREATE TABLE #Src{table} (" + ", ".join(f"[{c}] {t}" for c, t in columns) + ");"
        )
        rows = rows_by_table[table]
        row_placeholder = "(" + ", ".join(["%s"] * len(columns)) + ")"
        for i in range(0, len(rows), _STAGE_AD_GRUPPE_BATCH_SIZE):
            chunk = rows[i : i + _STAGE_AD_GRUPPE_BATCH_SIZE]
            cur.execute(
                f"INSERT INTO #Src{table} ({column_list}) VALUES "
                + ", ".join([row_placeholder] * len(chunk)),
                tuple(v for row in chunk for v in row),
            )

    for table, columns in _AD_GRUPPE_TABLES:
        column_list = ", ".join(f"[{c}]" for c, _ in columns)
        cur.execute(f"TRUNCATE TABLE [sec].[{table}];")
        cur.execute(
            f"INSERT INTO [sec].[{table}] ({column_list}, [dw_timestamp_update]) "
            f"SELECT {column_list}, {WRITE_TIMESTAMP_UTC} FROM #Src{table};"
        )
        inserted[table] = cur.rowcount
        cur.execute(f"DROP TABLE #Src{table}")
    conn.commit()

    print(
        f"  sec.ADGruppe: {inserted['ADGruppe']} rækker, sec.ADGruppeMedlem: "
        f"{inserted['ADGruppeMedlem']} rækker indsat (truncate+insert)"
    )
    return inserted


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Indlæs HealthPipe AD JSONL-data i sec.RolleDomaene, sec.RBOrganisation, "
            "sec.ADGruppe, sec.ADGruppeMedlem, "
            "sec.RolleDomaeneHistorik og sec.SORTildelingHistorik"
        )
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Vis data og SQL uden at eksekvere mod databasen",
    )
    args = parser.parse_args()

    _load_dotenv_repo_root()

    # Skriv til STAGING (sandhedskilden). Den nattlige Dagster-sync
    # (dso_sync_security-gruppen) propagerer staging->DSO. dim.Organisation (til RBOrganisation-join) findes på staging.
    host = (os.environ.get("MSSQL_TARGET_STAGING_HOST") or "mssql").strip()
    port = int((os.environ.get("MSSQL_TARGET_STAGING_PORT") or "1433").strip())
    db = (os.environ.get("MSSQL_TARGET_STAGING_DB") or "staging").strip()
    user = (os.environ.get("MSSQL_TARGET_STAGING_USER") or "").strip()
    password = (os.environ.get("MSSQL_TARGET_STAGING_PASSWORD") or "").strip()

    if not user or not password:
        print("FEJL: MSSQL_TARGET_STAGING_USER og MSSQL_TARGET_STAGING_PASSWORD skal være sat.")
        return 2

    try:
        min_ratio = _min_count_ratio()
        max_removed_grants_ratio = _max_removed_grants_ratio()
        max_lost_users_ratio = _max_lost_users_ratio()
        if security_seed.seed_enabled():
            print("Testbrugere (seed): slået til")
    except ValueError as e:
        print(f"FEJL: {e}")
        return 2

    script_dir = Path(__file__).resolve().parent
    default_output_dir = script_dir / "output"

    rolle_jsonl = Path(
        os.environ.get("LDAP_HP_OUTPUT_ROLE_JSONL")
        or str(default_output_dir / "healthpipe_roller.jsonl")
    )
    org_jsonl = Path(
        os.environ.get("LDAP_HP_OUTPUT_JSONL")
        or str(default_output_dir / "healthpipe_grupper.jsonl")
    )
    fejlede_jsonl = Path(
        os.environ.get("LDAP_HP_OUTPUT_FEJLEDE_OPSLAG_JSONL")
        or str(default_output_dir / "healthpipe_fejlede_opslag.jsonl")
    )
    grupper_jsonl = Path(
        os.environ.get("LDAP_HP_OUTPUT_GRUPPER_JSONL")
        or str(default_output_dir / "healthpipe_ad_grupper.jsonl")
    )

    print(f"MSSQL: {host}:{port}/{db}")
    print(f"Input Rolle JSONL:  {rolle_jsonl}")
    print(f"Input Org JSONL:    {org_jsonl}")
    if args.dry_run:
        print("Mode: DRY-RUN (ingen ændringer)")
    print("-" * 60)

    rolle_rows = _read_jsonl(rolle_jsonl)
    org_rows = _read_jsonl(org_jsonl)
    if not fejlede_jsonl.is_file():
        print(f"FEJL: {fejlede_jsonl} mangler — kør eksporten igen.")
        return 2
    fejlede_opslag = _read_jsonl(fejlede_jsonl)
    if not grupper_jsonl.is_file():
        print(f"FEJL: {grupper_jsonl} mangler — kør eksporten igen.")
        return 2
    grupper = _read_jsonl(grupper_jsonl)

    print(f"Læst {len(rolle_rows)} rolle-rækker fra {rolle_jsonl.name}")
    print(f"Læst {len(org_rows)} org-rækker fra {org_jsonl.name}")
    print(f"Læst {len(fejlede_opslag)} fejlede medlemsopslag fra {fejlede_jsonl.name}")
    print(f"Læst {len(grupper)} grupper fra {grupper_jsonl.name}")
    try:
        _validate_no_failed_lookups(fejlede_opslag)
    except FailedMemberLookupsError as e:
        print(f"FEJL: {e}")
        return 5

    if not rolle_rows and not org_rows:
        print("Ingen data at indlæse — afslutter.")
        return 0

    rolle_domaene_rows = _build_rolle_domaene_rows(
        rolle_rows, warn=lambda m: print(f"ADVARSEL: {m}")
    )
    historik: list[tuple[_HistorikTabel, list[tuple]]] = [
        (_ROLLE_DOMAENE_HISTORIK, rolle_domaene_rows),
        (_SOR_TILDELING_HISTORIK, _build_sor_tildeling_rows(org_rows)),
    ]
    gruppe_rows, medlem_rows = _build_ad_gruppe_rows(grupper)

    if args.dry_run:
        # Guard'en kræver en åben forbindelse (COUNT(*) mod måltabellen) og
        # køres derfor IKKE i dry-run (min_ratio er valideret, men ubrugt her).
        _load_rolle_domaene(None, rolle_domaene_rows, dry_run=True, min_ratio=min_ratio)
        _load_rb_organisation(
            None,
            org_rows,
            dry_run=True,
            min_ratio=min_ratio,
            max_removed_grants_ratio=max_removed_grants_ratio,
            max_lost_users_ratio=max_lost_users_ratio,
        )
        for tabel, rows in historik:
            _load_historik(None, tabel, rows, run_id="", dry_run=True)
        _load_ad_grupper(None, gruppe_rows, medlem_rows, dry_run=True)
        print("-" * 60)
        print("DRY-RUN færdig — ingen ændringer foretaget.")
        return 0

    try:
        conn = _connect(host, port, db, user, password)
    except Exception as e:
        print(f"FEJL: Kunne ikke forbinde til MSSQL ({type(e).__name__}): {e}")
        return 1

    try:
        rd_ins, _ = _load_rolle_domaene(
            conn, rolle_domaene_rows, dry_run=False, min_ratio=min_ratio
        )
        rb_metrics = _load_rb_organisation(
            conn,
            org_rows,
            dry_run=False,
            min_ratio=min_ratio,
            max_removed_grants_ratio=max_removed_grants_ratio,
            max_lost_users_ratio=max_lost_users_ratio,
        )
        run_id = f"cli-{uuid.uuid4()}"
        historik_metrics = {
            tabel.name: _load_historik(
                conn,
                tabel,
                rows,
                run_id=run_id,
                dry_run=False,
            )
            for tabel, rows in historik
        }
        ad_gruppe_ins = _load_ad_grupper(conn, gruppe_rows, medlem_rows, dry_run=False)
    except ExtractTooSmallError as e:
        print(f"FEJL: {e}")
        try:
            conn.close()
        except Exception:
            pass
        return 3
    except EmptySorHierarchyError as e:
        print(f"FEJL: {e}")
        try:
            conn.close()
        except Exception:
            pass
        return 4
    except Exception as e:
        print(f"FEJL: Indlæsning fejlede ({type(e).__name__}): {e}")
        try:
            conn.close()
        except Exception:
            pass
        return 1

    print("-" * 60)
    print(f"RolleDomaene:    {rd_ins} rækker indsat")
    print(
        f"RBOrganisation:  {rb_metrics['rows_new']} rækker "
        f"({rb_metrics['users_new']} brugere) swappet ind"
    )
    for name, metrics in historik_metrics.items():
        print(f"{name}: {metrics['closed']} lukket, {metrics['inserted']} indsat")
    for name, count in ad_gruppe_ins.items():
        print(f"{name}: {count} rækker indsat")

    try:
        conn.close()
    except Exception:
        pass

    return 0


if __name__ == "__main__":
    sys.exit(main())
