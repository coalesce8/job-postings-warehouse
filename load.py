"""Load the JSON envelopes written by ``ingest.py`` into the raw DuckDB database.

Every ``*.json`` directly in a date directory, ``$JOBS_RAW_DATA_DIR/<YYYY-MM-DD>/``,
is a pull. Its ``pull_id`` is derived from the path (``<YYYY-MM-DD>_<file stem>``).
Each pull's ``pull_date`` is its directory name, the UTC date the collection run
started.

Two modes:

- No arguments: load every pull not yet in ``raw_pull_metadata``, each in its own
  transaction. A failed file is logged and skipped, and the script exits 1 at the end.
- ``--date YYYY-MM-DD``: replace one pull date. In a single transaction, delete
  everything previously loaded for that date, then load every ``*.json`` in its
  directory. Any error rolls back the whole date and propagates. Used by Airflow.
"""

import argparse
import json
import logging
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb

from dates import parse_date

log = logging.getLogger(__name__)


def require_env(name):
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Set the {name} environment variable (see .env.example)")
    return value


def get_db(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_pull_metadata (
            pull_id             VARCHAR PRIMARY KEY,  -- derived from filename, deterministic
            pull_date           DATE,                 -- directory name: UTC date of the pull
            fetched_at          TIMESTAMP,
            country_code        VARCHAR,
            max_days_old        INTEGER,
            sort_by             VARCHAR,
            search_params       VARCHAR,              -- full params dict as JSON
            max_pages           INTEGER,              -- client-side cap on pages requested
            pages_with_results  INTEGER,
            total_count         INTEGER,              -- Adzuna's `count` for this query
            mean_salary         DOUBLE,               -- Adzuna's `mean` for this query
            source_file         VARCHAR,
            loaded_at           TIMESTAMP,
            results_received    INTEGER,              -- jobs in the file, duplicates included
            results_unique      INTEGER               -- distinct job IDs, i.e. rows in raw_jobs
        )
    """)
    # Databases created before these columns existed. Old rows stay NULL until
    # their date is reloaded with --date.
    for column in ("results_received", "results_unique"):
        con.execute(f"ALTER TABLE raw_pull_metadata ADD COLUMN IF NOT EXISTS {column} INTEGER")
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_jobs (
            pull_id              VARCHAR,
            job_id               VARCHAR,
            title                VARCHAR,
            company              VARCHAR,
            location_display     VARCHAR,
            location_area        VARCHAR,
            latitude             DOUBLE,
            longitude            DOUBLE,
            category_tag         VARCHAR,
            category_label       VARCHAR,
            salary_min           DOUBLE,
            salary_max           DOUBLE,
            salary_is_predicted  VARCHAR,
            contract_time        VARCHAR,
            contract_type        VARCHAR,
            created              VARCHAR,
            description          VARCHAR,
            redirect_url         VARCHAR,
            PRIMARY KEY (pull_id, job_id)
        )
    """)
    return con


def pull_date_for(path):
    # Raises ValueError for a directory that isn't a YYYY-MM-DD date.
    return date.fromisoformat(path.parent.name)


def pull_id_for(path):
    return f"{path.parent.name}_{path.stem}"


def loaded_pull_ids(con):
    return {row[0] for row in con.execute("SELECT pull_id FROM raw_pull_metadata").fetchall()}


def insert_metadata(con, pull_id, pull_date, envelope, source_file, received, unique):
    params = envelope.get("params", {})
    con.execute("""
        INSERT INTO raw_pull_metadata (
            pull_id, pull_date, fetched_at, country_code, max_days_old, sort_by, search_params,
            max_pages, pages_with_results, total_count, mean_salary, source_file, loaded_at,
            results_received, results_unique
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, [
        pull_id,
        pull_date,
        envelope.get("fetched_at"),
        envelope["country"],
        params.get("max_days_old"),
        params.get("sort_by"),
        json.dumps(params, ensure_ascii=False),
        envelope.get("max_pages"),
        envelope.get("pages_with_results"),
        envelope.get("count"),
        envelope.get("mean"),
        str(source_file),
        # Naive UTC: a tz-aware value would be cast to TIMESTAMP in the
        # session's local TimeZone, silently storing local time.
        datetime.now(timezone.utc).replace(tzinfo=None),
        received,
        unique,
    ])


def insert_jobs(con, pull_id, jobs):
    rows = []
    for job in jobs:
        company = job.get("company") or {}
        location = job.get("location") or {}
        category = job.get("category") or {}
        rows.append((
            pull_id,
            job.get("id"),
            job.get("title"),
            company.get("display_name"),
            location.get("display_name"),
            json.dumps(location.get("area", []), ensure_ascii=False),
            job.get("latitude"),
            job.get("longitude"),
            category.get("tag"),
            category.get("label"),
            job.get("salary_min"),
            job.get("salary_max"),
            job.get("salary_is_predicted"),
            job.get("contract_time"),
            job.get("contract_type"),
            job.get("created"),
            job.get("description"),
            job.get("redirect_url"),
        ))
    if not rows:
        return
    con.executemany("""
        INSERT INTO raw_jobs (
            pull_id, job_id, title, company, location_display, location_area,
            latitude, longitude, category_tag, category_label,
            salary_min, salary_max, salary_is_predicted,
            contract_time, contract_type,
            created, description, redirect_url
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT DO NOTHING
    """, rows)


def insert_file(con, path):
    """Insert one envelope, in the caller's transaction; returns (received, unique) job counts."""
    with path.open("r", encoding="utf-8") as f:
        envelope = json.load(f)

    pull_id = pull_id_for(path)
    jobs = envelope.get("results", [])
    # Paging a date-sorted result set while new postings arrive shifts results
    # across page boundaries: some jobs come back twice and as many are skipped.
    # ON CONFLICT DO NOTHING keeps one copy, so count what is actually stored.
    received = len(jobs)
    unique = len({job.get("id") for job in jobs})
    insert_metadata(con, pull_id, pull_date_for(path), envelope, path, received, unique)
    insert_jobs(con, pull_id, jobs)
    return received, unique


def log_loaded(received, unique):
    if received == unique:
        log.info("Loaded %d jobs", unique)
    else:
        log.info("Loaded %d jobs (%d received, %d duplicate IDs dropped)",
                 unique, received, received - unique)


def load_file(con, path):
    """Load one envelope atomically; returns (received, unique) job counts."""
    con.begin()
    try:
        counts = insert_file(con, path)
        con.commit()
    except Exception:
        con.rollback()
        raise
    return counts


def load_date(con, raw_dir, pull_date):
    """Replace everything loaded for one pull date with its directory's files, atomically."""
    # Same files check_raw.py checks: *.json directly in the date's directory.
    paths = sorted((raw_dir / pull_date.isoformat()).glob("*.json"))
    if not paths:
        # Without this, a missing directory would delete the date and load nothing.
        raise SystemExit(f"No *.json for {pull_date} in {raw_dir}")

    con.begin()
    try:
        # raw_jobs first: its rows for the date are found via raw_pull_metadata.
        deleted_jobs = con.execute("""
            DELETE FROM raw_jobs WHERE pull_id IN (
                SELECT pull_id FROM raw_pull_metadata WHERE pull_date = ?
            )
        """, [pull_date]).fetchone()[0]
        deleted_pulls = con.execute(
            "DELETE FROM raw_pull_metadata WHERE pull_date = ?", [pull_date]
        ).fetchone()[0]
        log.info("Deleted %d pulls, %d jobs for %s", deleted_pulls, deleted_jobs, pull_date)

        for path in paths:
            log.info("Loading %s ...", path)
            log_loaded(*insert_file(con, path))
        con.commit()
    except BaseException:
        con.rollback()
        raise
    log.info("Loaded %d pulls for %s", len(paths), pull_date)


def load_all(con, raw_dir):
    failed = []
    already_loaded = loaded_pull_ids(con)
    # Same files as load_date, for every date at once.
    for path in sorted(raw_dir.glob("*/*.json")):
        if pull_id_for(path) in already_loaded:
            continue
        log.info("Loading %s ...", path)
        try:
            counts = load_file(con, path)
        except (json.JSONDecodeError, KeyError, ValueError, duckdb.Error) as e:
            log.error("Failed to load %s: %r", path, e)
            failed.append(path)
            continue
        log_loaded(*counts)
    return failed


def main():
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--date", type=parse_date, help="replace this pull date (YYYY-MM-DD) instead of loading new pulls"
    )
    args = parser.parse_args()

    raw_dir = Path(require_env("JOBS_RAW_DATA_DIR"))
    db_path = Path(require_env("JOBS_RAW_DB_PATH"))

    con = get_db(db_path)
    try:
        if args.date:
            load_date(con, raw_dir, args.date)
            return
        failed = load_all(con, raw_dir)
    finally:
        con.close()

    if failed:
        log.error("Failed files: %s", ", ".join(str(p) for p in failed))
        sys.exit(1)


if __name__ == "__main__":
    main()
