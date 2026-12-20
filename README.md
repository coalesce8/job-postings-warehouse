# Job Postings Analytics Pipeline

Pull job postings from the [Adzuna API](https://developer.adzuna.com/) daily for the UK, Italy, the Netherlands, Spain and Poland, land the raw JSON in git, load it into DuckDB with an orchestrated, idempotent per-date pipeline, and model it into a Kimball-style star schema with dbt, on DuckDB locally and on Snowflake. The motivating question is how the rate at which job ads state a salary changes over time, per country, as EU member states transpose the [Pay Transparency Directive (EU) 2023/970](https://eur-lex.europa.eu/eli/dir/2023/970/oj) (transposition deadline 7 June 2026), with non-EU markets such as the UK as controls.

## Architecture

```mermaid
flowchart LR
    API[Adzuna API] -->|ingest.py<br/>GitHub Actions, daily| RAW[data/raw/&lt;date&gt;/*.json<br/>committed to git]
    RAW -->|git pull| DAG

    subgraph DAG[Airflow DAG adzuna_daily, one run per pull date]
        direction LR
        S[sync_raw] --> C[check_raw] --> L[load_raw<br/>load.py --date] --> B[dbt_build]
    end

    L --> RDB[(jobs_raw.duckdb<br/>raw_pull_metadata, raw_jobs)]
    RDB -->|read-only attach| B
    B --> ADB[(jobs_analytics.duckdb<br/>staging + star schema)]

    RDB -.->|load_snowflake.py<br/>manual for now| SFRAW[(Snowflake<br/>RAW.ADZUNA)]
    SFRAW -.->|dbt build --target snowflake| SFA[(Snowflake<br/>ANALYTICS.ANALYTICS)]
```

1. **Collect.** A GitHub Actions workflow runs `ingest.py` once a day and commits each country's API response, verbatim, under `data/raw/<YYYY-MM-DD>/`. The raw JSON is the system of record: everything downstream can be rebuilt from it.
2. **Process.** An Airflow DAG, `adzuna_daily`, processes one pull date per run: pull the latest commits, check the date's files, replace that date in the raw database, and rebuild and test the warehouse with dbt.
3. **Warehouse.** dbt builds the same models on DuckDB (local, scheduled) and Snowflake (cloud). Cross-database macros keep one codebase for both.

Ingestion and transformation never share write access to the same database: dbt attaches the raw DuckDB file read-only and writes a separate analytics file. On Snowflake, separate roles enforce the same split (see [Snowflake](#snowflake)).

### The pipeline, step by step

- **`ingest.py`** loops over `COUNTRY_CODES`, requests the most recent postings for each (`max_days_old=1`, `sort_by=date`, up to `MAX_PAGES = 14` pages of 50, i.e. 700 postings per country per day), and writes one JSON envelope per country per run to `$JOBS_RAW_DATA_DIR/<YYYY-MM-DD>/adzuna_<country>_<HHMMSS>.json`. The envelope records the search parameters, Adzuna's total match count and mean salary for the query, and how many pages actually returned results, alongside the raw job objects.
- **`check_raw.py --date D`** is a quality gate in front of the load. It fails, naming *every* problem rather than the first, unless the date has a file for every country in `COUNTRY_CODES`, every file parses, its `country` matches its filename, and its `fetched_at` falls on that date. A partial or corrupt day fails here rather than loading and leaving a gap nothing points to. It only reads.
- **`load.py`** loads the envelopes into `raw_pull_metadata` (one row per file/pull) and `raw_jobs` (one row per job per pull). It has two modes:
  - `--date D` (used by Airflow) **replaces one pull date in a single transaction**: delete everything loaded for that date, then load every file in its directory. Any error rolls back the whole date. The transaction boundary matches the scheduling unit, so a run that dies mid-load leaves the previous state intact. This has been tested for real: a VM crash during a backfill interrupted a load partway through a date, and the rerun found nothing to clean up.
  - With no arguments it loads every pull not yet in the database, one transaction per file, and skips and reports files that fail.

  Each pull records `results_received` (jobs in the file) and `results_unique` (distinct job IDs, i.e. rows stored), because paging can return the same job twice (see [Analysis](#analysis-disclosure-over-time)).
- **dbt** (`job_postings/`) builds staging and the star schema, and runs its data tests on every build.

### Airflow

`airflow/dags/adzuna_daily.py` runs `sync_raw → check_raw → load_raw → dbt_build` once per pull date, at 20:00 UTC, several hours after the GitHub pull normally lands.

- **One run = one date, and dates are idempotent.** The run processes `params.run_date` if a manual trigger set one, otherwise the date of the logical date. Reprocessing any date gives the same state, in any order, so `catchup=True` is safe: days missed while the machine was off run, oldest first, when the scheduler comes back. `max_active_runs=1` because DuckDB allows one writer.
- **Airflow runs only what's on `main`.** Tasks run in Airflow's own clone of the repo (`$REPO_DIR`, updated by `sync_raw`), never in a working copy, and use that clone's project venv rather than Airflow's. Every task is a plain script that also runs from a terminal without Airflow.
- **Untrusted input stays out of shell strings.** `run_date` comes from trigger params, i.e. user input, so it reaches the scripts through `env`, not by templating it into `bash_command`.
- **Retries only where failure is transient.** `sync_raw` (network) retries twice. `check_raw`, `load_raw` and `dbt_build` don't retry, because their failures are deterministic.

Reprocess a date with `airflow dags trigger adzuna_daily --conf '{"run_date": "2026-12-20"}'`.

### Snowflake

`snowflake/setup.sql` creates the account layout, and `snowflake/guardrails.sql` caps its cost. Both are re-runnable.

- **Least privilege.** `LOADER` (user `LOADER_SVC`) owns the raw tables and can't see `ANALYTICS`. `TRANSFORMER` (user `DBT_SVC`) reads `RAW.ADZUNA` and owns `ANALYTICS.ANALYTICS`. `SYSADMIN` owns both databases, so neither service role can drop them. Both users are service users with key-pair authentication only.
- **Cost guardrails.** One X-Small warehouse that suspends after 60 s idle, a 10-minute statement timeout (the default is 48 hours), and a monthly resource monitor of 10 credits that notifies at 75% and suspends at 100%. Expected use is 1–2 credits a month.
- **Load.** `load_snowflake.py` copies the raw DuckDB tables to `RAW.ADZUNA` through Parquet and table stages, reloads each table in a transaction, and checks that the row counts match on both sides.
- **Same dbt project.** `dbt build --target snowflake` builds the same models. The macros in `macros/cross_db.sql` cover the differences: timezone conversion where a local time is ambiguous at a DST change, day-of-week without depending on Snowflake's `WEEK_START`, and timestamp types that don't depend on `TIMESTAMP_TYPE_MAPPING`.

The Snowflake path is run by hand for now. Scheduling it in the DAG is on the [next steps](#what-id-do-next) list.

## Data model

One fact, five dimensions, two aggregates, staging → marts. Type casting, null-standardisation and key generation happen once in staging (`stg_adzuna__jobs`), so the mart layer is just joins and business logic.

| Model | Grain / key strategy |
|---|---|
| `fct_job_postings` | One row per job posting. The same job is returned by consecutive daily pulls, so the fact keeps only the **first observation** of each `job_id` (`times_seen` records how many pulls returned it). FKs to all five dimensions; salary measures (min/max/mid, range width); `salary_status` and `is_salary_disclosed`; contract attributes. |
| `dim_country` | One row per Adzuna country endpoint, built from the `country_codes` seed: currency, EU membership, `pay_transparency_effective_date`, whether pay must appear in the ad itself, and free-text legislation notes. The seed is the place to edit as legislation lands. |
| `dim_category` | Adzuna's category tag, natural key. Tags are shared across Adzuna markets but labels are localised, so the UK (English) label is preferred. The `tag_type` mapping has no default: an unclassified tag from a new market fails the `not_null` test rather than silently landing in a bucket. |
| `dim_company` | Natural key (`lower(company_name)`); see entity-resolution caveat below. |
| `dim_location` | Hashed surrogate key (`dbt_utils.generate_surrogate_key`) over Adzuna's up-to-four-level location breakdown. Location is inherently a composite, so the hash collapses however many levels are available into one join column. |
| `dim_date` | Generated date spine (`dbt_utils.date_spine`) from a week before the first pull to a week after the latest loaded pull date, so a date with zero postings still has a row and the row count depends only on the data, not on the day it's built. `full_date` is the DATE; `date_key` is the integer `YYYYMMDD` surrogate the fact stores. |
| `agg_disclosure_daily` | One row per country per **posting date**: `postings`, `disclosed`, `predicted`, `absent` and the corresponding rates, plus `days_since_pay_transparency_effective` and `is_post_pay_transparency` from `dim_country`. This is the table for plotting disclosure rate over time and for before/after comparisons in event time. |
| `agg_disclosure_by_category` | One row per `dim_category` where `tag_type = 'Occupation'`, with postings and disclosure rate. Blended across countries; useful as a category-mix covariate for the time series (see below). |

The marts are currently views (dbt's default). Materialising them as tables is the first item on the [next steps](#what-id-do-next) list.

### Salary status

`salary_status` on the fact distinguishes three cases that a single boolean conflates:

| `salary_status` | Meaning |
|---|---|
| `disclosed` | The ad stated a salary (`salary_is_predicted = 0` and a salary value is present). |
| `predicted` | The ad had no salary; Adzuna estimated one (`salary_is_predicted = 1`). |
| `absent` | No salary at all. Rare in the UK, where Adzuna predicts whenever the ad is silent, but common in other markets. |

`is_salary_disclosed` is `salary_status = 'disclosed'`, so postings with no salary count as *not* disclosed. This matters for cross-country comparisons: treating "not predicted" as "disclosed" would inflate the rate wherever Adzuna doesn't predict.

## Engineering decisions

- **Raw JSON is the system of record.** `ingest.py` writes the API response verbatim and the workflow commits it; both DuckDB files can be rebuilt from the files at any time, and new fields can be picked up later without re-pulling.
- **A written idempotency contract, with tests.** The state of both DuckDB files depends only on which dates have been processed, not on how often or in what order. "Identical" is defined precisely: the same row counts per table and per `pull_date`, and the same content in every column except load and build timestamps. `compare_state.py` checks it with an order-independent, duplicate-sensitive checksum per table. The acceptance tests cover rerun, order, backfill from empty, missing day, partial day, corrupt file, load failure and dbt test failure.
- **Transactions match the scheduling unit.** `load.py --date` replaces a whole date in one transaction, so a crash mid-load rolls back to the previous state and a rerun simply redoes the date. `raw_pull_metadata` is keyed on a `pull_id` derived from the file path, and `raw_jobs` on `(pull_id, job_id)`.
- **Grain is enforced where it changes.** Staging keeps the raw `(pull_id, job_id)` grain; the fact reduces to `job_id` with a `row_number()` over `fetched_at`, with `pull_id` as a deterministic tiebreak (a CTE rather than `QUALIFY`, so the pattern ports to Postgres). Both grains have uniqueness tests.
- **First observation wins.** A posting's salary as first seen is the relevant one for the disclosure question; later pulls of the same job don't overwrite it.
- **Type casting happens once, in staging.** `salary_is_predicted` and `created` are strings in the raw source; `stg_adzuna__jobs` casts them once (to `boolean` and a naive UTC `timestamp`).
- **All timestamps are naive UTC.** `ingest.py` records `fetched_at` in UTC, and `load.py` stores it and `loaded_at` as naive UTC `TIMESTAMP`s, converting explicitly rather than relying on the session timezone, so the raw database is identical regardless of the machine that loads it. Staging passes them through untouched. Adzuna's `created` carries a `Z` but is actually wall-clock time in the market's own timezone (see Data quality), so the seed records each market's IANA timezone and staging converts `created` to `posted_at_utc` with it; the raw wall-clock value is kept alongside as `posted_at_local`. One consequence: a UTC "day" starts at 01:00 in London and 02:00 in Warsaw, which is immaterial at daily granularity and irrelevant at weekly.
- **Country reference data lives in one seed.** `seeds/country_codes.csv` holds the code → name → currency mapping and the legislation columns. Staging joins it for currency (a country missing from the seed fails the `not_null` test rather than getting a placeholder), `dim_country` is built from it, and a singular test (`assert_country_mapping_valid`) checks that the country name Adzuna returns matches the seed. Adding a country means adding one CSV row (and the code to `COUNTRY_CODES` in `ingest.py`).
- **Key strategy chosen per dimension, not uniformly.** Natural keys where a column is already clean and unique; a hashed surrogate key only where the dimension is genuinely composite (location).
- **Credentials and paths via environment variables only.** `ADZUNA_APP_ID` / `ADZUNA_APP_KEY`, `JOBS_RAW_DATA_DIR`, `JOBS_RAW_DB_PATH` and `JOBS_ANALYTICS_DB_PATH` are read from the environment; the scripts fail fast with a clear error if one is missing. `profiles.yml` reads the same variables, so ingestion and dbt can never point at different files by accident. Snowflake uses key-pair files outside the repo, never passwords.
- **Per-country error isolation, except for rate limits.** One country's API failure (HTTP, network, bad JSON) is logged and the run continues; the process exits non-zero at the end if anything failed. An HTTP 429 aborts the run immediately without retrying, because retries count against the daily cap and every further call would fail too. Calls are spaced `REQUEST_DELAY_SECONDS = 2.5` apart to stay under the per-minute limit, so a full run takes about three minutes.
- **A missed day is lost.** `max_days_old=1` means a day that isn't pulled can't be recovered later, so the daily job needs to actually run daily (five countries at 14 pages is 70 calls, within the free tier's daily budget). GitHub Actions can delay or skip scheduled runs, so check `raw_pull_metadata` for gaps (see Data quality for the known ones). Because each pull is the most recent 700 postings at fetch time, it is a slice of the day; the schedule is fixed at one UTC time so that slice is comparable across days.

## Analysis: disclosure over time

The daily pull is designed for an event-study style comparison: each country's disclosure rate over time, aligned on the date its pay-transparency rules took effect (`days_since_pay_transparency_effective` in `agg_disclosure_daily`), with the UK as a never-treated control. Things to keep in mind when reading the series:

- **Only within-country change is meaningful; levels across countries are not comparable.** Adzuna's salary extraction varies by market: Austria, where salary in the ad has been legally required since 2011, showed 0 of 100 postings with a salary, and Germany 0 of 700. So a low `disclosure_rate` in one market versus another reflects Adzuna's parsing as much as employer behaviour. The question the data can answer is whether a country's *own* rate moves when its rules change, relative to the UK's over the same period.
- **The directive doesn't require pay in the ad.** Article 5 requires employers to give applicants the pay or pay range *before the interview*, which can be in the ad or elsewhere. Some national transpositions go further and require it in the ad itself; `dim_country.requires_pay_in_job_ad` records which. The interesting contrast is between those two groups, not just EU vs non-EU.
- **Category mix is a confound.** Disclosure varies strongly by occupation category, so a shift in the category mix of the daily sample moves the raw rate without any change in behaviour. `agg_disclosure_by_category` and `category_key` on the fact are there to standardise the daily rate to a fixed category mix.
- **Sample size and timing.** Each pull is the most recent `MAX_PAGES × 50` postings at fetch time, so for high-volume markets it's a slice of the day, and whichever job-board feed imported last dominates it (a first 100-posting pull for Germany was two employers' bulk feeds). At the base rates seen outside the UK (5–15%), a day of 100 postings has a ±3pp standard error, the same size as any plausible legislative effect; 600 per day and weekly aggregation are the minimum for the comparison to mean anything. `raw_pull_metadata.pages_with_results = max_pages` flags truncated pulls; `total_count` gives Adzuna's own daily volume for the query.
- **Paging drops some postings.** Paging takes ~35 s while new postings keep arriving at the top of the date-sorted results, so pages shift: some jobs come back twice and the same number are never seen. The loader keeps one copy, and `results_received − results_unique` counts the duplicates, which also estimates the jobs missed. It's usually a handful per 700, but the 2026-10-28 Netherlands pull lost 79 (11%).
- **Adzuna only predicts salaries in the UK.** In the first pull every non-UK posting was either `disclosed` or `absent`; `predicted` was UK-only. That is why `salary_status` is three-valued.
- **Adzuna's prediction model is itself a moving part.** If Adzuna changes when it predicts a salary, `salary_status` shifts everywhere at once. The non-EU controls are the check for that.
- **The most recent date is always partial.** A daily pull with `max_days_old=1` sees only part of today's postings; the rest arrive in tomorrow's pull.

## Data quality

- **Days with no pull.** 2026-11-19, 12-03, 12-05, 12-12, 12-13, 12-16 and 12-19 have no data: the pull ran locally while GitHub Actions minutes were used up, and the machine was off on those days. With `max_days_old=1` they can't be re-pulled, so the daily series has gaps on those dates.
- **Company names aren't entity-resolved:** "Acme Ltd" and "Acme Limited" count as two employers.
- **Adzuna's category taxonomy isn't mutually exclusive by construction** (an IT role at a hospital could plausibly be "IT" or "Healthcare"); boundary cases land in one category arbitrarily, which caps how much weight any single category-level finding can bear.
- **Location depth varies by country.** `location.area` has up to four levels, and what level 2–4 mean differs between markets; `dim_location.granularity_level` records how many were present.
- **Markets checked and left out.** On 2026-09-21, 2-page test pulls found no salary data at all for `de` (0 of 700), `at` (0 of 100) and `fr` (0 of 100, and 100% category `unknown`); `be` had 12 of 100 but the values were unannualised daily/monthly rates from a single agency. The raw files are kept under `data/excluded/`. Germany's two pulls from that day remain in the raw database and the seed, so its rows appear in the marts with a 0% rate.
- **Salary units outside the UK are not verified.** Adzuna annualises UK salaries; the Belgian sample showed daily and monthly figures passed through as-is. Salary *levels* in `fct_job_postings` for non-UK markets should be sanity-checked before use; the disclosure flag is unaffected.
- **`created` is local time with a misleading `Z`.** In every market the latest `created` in a pull is 1–2 hours *after* the UTC fetch time, consistent with wall-clock time in the market's timezone (BST for gb, CEST for the rest). Staging converts it to UTC using the market's timezone from the seed (`posted_at_utc`) and keeps the wall-clock value as `posted_at_local`.
- **`dim_country` legislation columns are hand-maintained** (`legislation_checked_on` says when). Several rows are expected to change during the observation window; a dbt snapshot over the seed would turn that into a type-2 history so each posting joins to the rule in force on its posting date.
- **`country_name` comes from Adzuna, not from the pull loop.** It is `location.area[0]` on each job. It is expected to always be present and is tested `not_null`; `assert_country_mapping_valid` fails if Adzuna spells a country differently from the seed.

## Testing and CI

- **dbt tests** run on every `dbt build`, in every DAG run: about 120, covering uniqueness at both grains, `not_null` and `relationships` on keys, accepted values and ranges, row-level expressions, and the singular test `assert_country_mapping_valid`.
- **CI** (`.github/workflows/ci.yml`) runs on pull requests and on pushes to `main`, skipping pushes that only add raw data. It runs ruff, then `check_raw.py` and `load.py` on a fixed two-date fixture (2026-10-28/29, checked out sparsely so CI doesn't download all of `data/raw`), then sqlfluff and `dbt build` against it. 2026-10-28 includes the Netherlands pull with 79 duplicate IDs, so the duplicate handling is exercised too.
- **Idempotency acceptance tests** (see Engineering decisions) are run by hand with `compare_state.py` (snapshot both databases, act, snapshot again, `diff`) and `make_test_date.py` (copies a real date to a scratch test date, so each test can break exactly one thing).

## Tech stack

Python · Airflow 3 · dbt · DuckDB · Snowflake · GitHub Actions · uv · ruff · sqlfluff

## Setup and running

**1. Install dependencies**
```
uv sync
```
Requires Python >=3.14 (pinned in `.python-version`). This installs the runtime dependencies plus two groups: `dev` (Jupyter and plotting, for notebooks) and `lint` (ruff, sqlfluff). CI installs only `lint`.

**2. Set environment variables**
```
cp .env.example .env
```
Fill in `ADZUNA_APP_ID` / `ADZUNA_APP_KEY` (free keys at [developer.adzuna.com](https://developer.adzuna.com/)), and absolute paths for `JOBS_RAW_DATA_DIR` (where the JSON files go), `JOBS_RAW_DB_PATH` (the raw DuckDB file) and `JOBS_ANALYTICS_DB_PATH` (dbt's warehouse file). `ingest.py` reads the data dir; `check_raw.py` and `load.py` read the data dir and the raw DB path; dbt's `profiles.yml` reads both DB paths. If you use [direnv](https://direnv.net/), a `job_postings/.envrc` containing `dotenv ../.env` will auto-load them for dbt; otherwise `export` the variables yourself before running the commands below.

**3. Pull, check and load**
```
uv run python ingest.py
uv run python check_raw.py --date 2026-12-20
uv run python load.py --date 2026-12-20   # or no --date: load every new file
```
`ingest.py` writes one JSON file per country to `$JOBS_RAW_DATA_DIR/<date>/`; set `COUNTRIES=gb,pl` to pull only a subset (e.g. the countries that failed in a daily run). Edit `COUNTRY_CODES`, `MAX_PAGES` or `SEARCH_PARAMS` in `ingest.py` to change scope, keeping `len(COUNTRY_CODES) * MAX_PAGES` within the API's daily call budget; when adding a country, also add its row to `job_postings/seeds/country_codes.csv`. Every step is safe to re-run.

**4. Build the warehouse**
```
cd job_postings
uv run dbt deps
uv run dbt build
```
`profiles.yml` writes the warehouse to `{{ env_var('JOBS_ANALYTICS_DB_PATH') }}` and attaches the raw database read-only via `{{ env_var('JOBS_RAW_DB_PATH') }}`. If the seed's columns change, run `uv run dbt seed --full-refresh` first (the default truncate-and-insert can't alter the table).

**5. Scheduled daily pull (GitHub Actions)**

`.github/workflows/pull_adzuna.yml` runs the pull daily and on manual dispatch. The cron is 09:17 UTC, but scheduled runs here consistently start 4–6 hours late, so pulls land around 14:17 UTC, mid-afternoon in all five markets. The odd minute avoids the queue at `:00`. Runners are ephemeral, so the workflow commits the new files under `data/raw/` back to the repository, then rebuilds both DuckDB files from them (`load.py`, then `dbt build`) as a validation step. A `concurrency` group stops a late scheduled run and a manual one from pushing at the same time.

To enable it, add `ADZUNA_APP_ID` and `ADZUNA_APP_KEY` as repository secrets. If a run fails for some countries, the files for the others are still committed and the run is marked failed; re-run it manually with the `countries` input set to just the failed codes (e.g. `gb,pl`), which sets `COUNTRIES` for `ingest.py` so the successful countries aren't pulled twice.

**6. Airflow**

Airflow 3 runs in its own uv venv (`airflow/.venv`), with its home, metadata database, clone of this repo and DuckDB files under `~/airflow`. `airflow/env.sh` sets all the paths:
```
source airflow/env.sh
airflow standalone
```
The UI is at http://localhost:8080. The DAG folder holds a symlink to `adzuna_daily.py` in Airflow's clone, so Airflow only ever runs code that is on `main`. Before deleting DB files or starting a backfill, check that nothing is running (`airflow dags list-runs adzuna_daily`): runs already in progress carry on and re-create the files, leaving the warehouse silently missing dates.

**7. Snowflake (optional)**

Run `snowflake/setup.sql`, then `snowflake/guardrails.sql`, as `ACCOUNTADMIN` in a Snowflake Workspace. Generate key pairs for `LOADER_SVC` and `DBT_SVC` into `~/.snowflake/`. Then:
```
uv run python load_snowflake.py
cd job_postings && uv run dbt build --target snowflake
```
Connection settings come from `SNOWFLAKE_*` variables (dbt) and `SNOWFLAKE_LOADER_*` variables (the loader), kept separate so the dbt settings can't switch the loader to the dbt user.

**8. Lint**
```
uv run ruff check .
cd job_postings && uv run sqlfluff lint models tests macros
```
CI runs both; sqlfluff's dbt templater compiles the models, so it needs a loaded raw database.

## What I'd do next

1. **Materialise the marts as tables**, then make `fct_job_postings` incremental, proving it with the idempotency harness: an incremental build must match a `--full-refresh`.
2. **Python unit tests and automated acceptance tests.** `check_raw`, `load.py --date` and the date parsing are near-pure and easy to test with pytest and in-memory DuckDB; the rerun, order and partial-day acceptance tests can run in CI.
3. **Schedule Snowflake**: load both raw tables in one transaction, per date, add the load and build to the DAG, and add `dbt source freshness`.
4. **Alerting**: a failure callback, so a red run doesn't depend on someone looking at the UI.
5. **Ad lifecycle**: first seen, last seen, days live, and whether salaries are added or changed after posting (a type-2 history of job attributes).
6. **Move raw data out of git** (it grows ~5 MB a day): land the JSON in S3 and load Snowflake from it through a storage integration and external stage, with the AWS resources (bucket, IAM role) created by a setup script alongside `snowflake/setup.sql`.
7. **A Power BI report** on the Snowflake marts: the event-study chart by country, treated vs control, and a pipeline-health page.
