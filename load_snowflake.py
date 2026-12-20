"""Copy the raw DuckDB tables into Snowflake's RAW.ADZUNA, replacing what is there.

Reads ``$JOBS_RAW_DB_PATH`` read-only, writes each table to Parquet, uploads it to
the Snowflake table's stage and reloads the table in one transaction: a failed
load leaves the previous contents in place. Ends by checking that the row counts
on both sides match.

Connects as LOADER_SVC, which can write RAW.ADZUNA and nothing else. Settings
default to the objects created by ``snowflake/setup.sql``; the user, role and key
have their own ``SNOWFLAKE_LOADER_*`` variables so the dbt profile's
``SNOWFLAKE_*`` ones can't switch the loader to the dbt user.
"""

import logging
import os
import sys
import tempfile
from pathlib import Path

import duckdb
import snowflake.connector

log = logging.getLogger(__name__)

# Snowflake versions of the tables created in load.py's get_db.
TABLES = {
    "raw_pull_metadata": """
        pull_id             VARCHAR,
        pull_date           DATE,
        fetched_at          TIMESTAMP_NTZ,
        country_code        VARCHAR,
        max_days_old        INTEGER,
        sort_by             VARCHAR,
        search_params       VARCHAR,
        max_pages           INTEGER,
        pages_with_results  INTEGER,
        total_count         INTEGER,
        mean_salary         FLOAT,
        source_file         VARCHAR,
        loaded_at           TIMESTAMP_NTZ,
        results_received    INTEGER,
        results_unique      INTEGER
    """,
    "raw_jobs": """
        pull_id              VARCHAR,
        job_id               VARCHAR,
        title                VARCHAR,
        company              VARCHAR,
        location_display     VARCHAR,
        location_area        VARCHAR,
        latitude             FLOAT,
        longitude            FLOAT,
        category_tag         VARCHAR,
        category_label       VARCHAR,
        salary_min           FLOAT,
        salary_max           FLOAT,
        salary_is_predicted  VARCHAR,
        contract_time        VARCHAR,
        contract_type        VARCHAR,
        created              VARCHAR,
        description          VARCHAR,
        redirect_url         VARCHAR
    """,
}

ADDED_COLUMNS = [
    ("raw_pull_metadata", "results_received", "INTEGER"),
    ("raw_pull_metadata", "results_unique", "INTEGER"),
]


def require_env(name):
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"Set the {name} environment variable (see .env.example)")
    return value


def connect_snowflake():
    env = os.environ.get
    return snowflake.connector.connect(
        account=env("SNOWFLAKE_ACCOUNT", "WDMRUBA-AS53498"),
        user=env("SNOWFLAKE_LOADER_USER", "LOADER_SVC"),
        private_key_file=env(
            "SNOWFLAKE_LOADER_PRIVATE_KEY_PATH",
            str(Path.home() / ".snowflake" / "loader_rsa_key.p8"),
        ),
        role=env("SNOWFLAKE_LOADER_ROLE", "LOADER"),
        warehouse=env("SNOWFLAKE_WAREHOUSE", "TRANSFORMING"),
        database=env("JOBS_RAW_DATABASE", "RAW"),
        schema=env("JOBS_RAW_SCHEMA", "ADZUNA"),
    )


def load_table(duck, sf, table, workdir):
    parquet = workdir / f"{table}.parquet"
    duck.execute(f"COPY {table} TO '{parquet}' (FORMAT parquet)")
    expected = duck.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

    cur = sf.cursor()
    cur.execute(f"CREATE TABLE IF NOT EXISTS {table} ({TABLES[table]})")
    # Tables created before these columns existed: MATCH_BY_COLUMN_NAME would
    # silently drop Parquet columns the table doesn't have.
    for t, column, data_type in ADDED_COLUMNS:
        if t == table:
            cur.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {data_type}")
    cur.execute(f"PUT 'file://{parquet}' @%{table} OVERWRITE = TRUE")
    try:
        cur.execute("BEGIN")
        cur.execute(f"DELETE FROM {table}")
        # FORCE: the file name repeats every run, and COPY skips files it has
        # already loaded.
        cur.execute(f"""
            COPY INTO {table} FROM @%{table}
            -- Without USE_LOGICAL_TYPE, DuckDB's microsecond timestamps are
            -- read as seconds.
            FILE_FORMAT = (TYPE = parquet USE_LOGICAL_TYPE = TRUE)
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
            FORCE = TRUE
            PURGE = TRUE
        """)
        loaded = cur.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        if loaded != expected:
            raise RuntimeError(f"{table}: loaded {loaded} rows, DuckDB has {expected}")
        cur.execute("COMMIT")
    except BaseException:
        cur.execute("ROLLBACK")
        raise
    log.info("%s: %d rows", table, loaded)


def main():
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    # Silence the connector's per-request INFO lines.
    logging.getLogger("snowflake.connector").setLevel(logging.WARNING)

    db_path = require_env("JOBS_RAW_DB_PATH")
    duck = duckdb.connect(db_path, read_only=True)
    sf = connect_snowflake()
    try:
        with tempfile.TemporaryDirectory() as workdir:
            for table in TABLES:
                load_table(duck, sf, table, Path(workdir))
    except (duckdb.Error, snowflake.connector.Error, RuntimeError) as e:
        log.error("Load failed: %s", e)
        sys.exit(1)
    finally:
        sf.close()
        duck.close()


if __name__ == "__main__":
    main()
