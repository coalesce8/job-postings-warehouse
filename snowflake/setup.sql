-- One-off Snowflake account setup for the job_postings dbt project.
-- Run once as ACCOUNTADMIN from a SQL file in a Workspace in the Snowflake
-- web UI (app.snowflake.com), with Run All.
-- Re-running is safe.
--
--   RAW.ADZUNA          raw tables loaded from DuckDB (dbt source `adzuna`)
--   ANALYTICS.ANALYTICS dbt models and seeds
--   TRANSFORMING        X-Small warehouse, suspends after 60s idle
--   TRANSFORMER         role that owns both databases
--   DBT_SVC             service user for dbt and the loader, key-pair auth

use role accountadmin;

-- Role, kept under SYSADMIN so admins inherit its objects.
create role if not exists transformer;
grant role transformer to role sysadmin;

-- Warehouse
create warehouse if not exists transforming
    warehouse_size = xsmall
    auto_suspend = 60
    auto_resume = true
    initially_suspended = true;
grant usage, operate on warehouse transforming to role transformer;

-- Databases, owned by the role so it can create schemas and tables in them.
create database if not exists raw;
create database if not exists analytics;
grant ownership on database raw to role transformer copy current grants;
grant ownership on database analytics to role transformer copy current grants;

use role transformer;
create schema if not exists raw.adzuna;
create schema if not exists analytics.analytics;

-- Service user: no password, signs in with the key in ~/.snowflake/dbt_rsa_key.p8
use role accountadmin;
create user if not exists dbt_svc
    type = service
    default_role = transformer
    default_warehouse = transforming
    default_namespace = analytics.analytics
    rsa_public_key = 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEApIjEs/JYZR0PlFlrMc3Caf7W+VSr0aMk5GCEwkQFSBcRnmeSR2YtzSpg9mVelv5UM4CaIHNCS7dcIKGz0HZKtcX2mTwlsyqdQS03j1zJ3sF7VxtFvzOOSltm2IMFQiz2N6uy13kxbdHko66wwbguER+cHdgatqNgWEaTiNx8a5ZdTjb4Ufnmus371OT5N6mAsCRC0iiW2d85+pClurZNwweaB1Solatzp7USFBLxCt02ymnzKmG9F5KYXCfICzQKv1E1Zh9NfRXOWx2UygB/o2YD2/gcaaX5X7YppQX/AOu7kOlVmP1aRfAW2rNv3FCxlklrnGXPn1IlKKjT4JppVwIDAQAB';
grant role transformer to user dbt_svc;

-- Check: expect TRANSFORMER in the first result, and the RSA_PUBLIC_KEY_FP row
-- in the second to be filled in.
show grants to user dbt_svc;
describe user dbt_svc;
