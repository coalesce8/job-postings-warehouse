-- Snowflake account setup for the job_postings project. Run as ACCOUNTADMIN
-- from a SQL file in a Workspace in the Snowflake web UI (app.snowflake.com),
-- with Run All. Re-running is safe, and brings an account set up by an earlier
-- version of this file to the layout below.
--
--   RAW.ADZUNA          raw tables, written by load_snowflake.py
--   ANALYTICS.ANALYTICS dbt models and seeds
--   TRANSFORMING        X-Small warehouse, suspends after 60s idle
--                       (cost guardrails: guardrails.sql)
--
--   LOADER       owns the raw tables; can't see ANALYTICS.   User LOADER_SVC
--   TRANSFORMER  reads RAW.ADZUNA; owns ANALYTICS.ANALYTICS.  User DBT_SVC
--   SYSADMIN     owns both databases and RAW.ADZUNA
--
-- Both users are service users with key-pair auth; private keys are in
-- ~/.snowflake/, outside the repo.

use role accountadmin;

-- Roles, kept under SYSADMIN so admins inherit their objects.
create role if not exists loader;
create role if not exists transformer;
grant role loader to role sysadmin;
grant role transformer to role sysadmin;

-- Warehouse. USAGE is enough for auto-resume; neither role can resize it.
create warehouse if not exists transforming
    warehouse_size = xsmall
    auto_suspend = 60
    auto_resume = true
    initially_suspended = true;
grant usage on warehouse transforming to role loader;
grant usage on warehouse transforming to role transformer;
revoke operate on warehouse transforming from role transformer;  -- granted by an earlier version

-- Databases, owned by SYSADMIN so neither service role can drop them.
create database if not exists raw;
create database if not exists analytics;
grant ownership on database raw to role sysadmin copy current grants;
grant ownership on database analytics to role sysadmin copy current grants;
grant usage on database raw to role loader;
grant usage on database raw to role transformer;
grant usage on database analytics to role transformer;

-- RAW.ADZUNA. LOADER owns the tables because only a table's owner can PUT to
-- its stage, which is how load_snowflake.py loads them. TRANSFORMER reads.
create schema if not exists raw.adzuna;
grant ownership on schema raw.adzuna to role sysadmin copy current grants;
grant usage, create table on schema raw.adzuna to role loader;
grant ownership on all tables in schema raw.adzuna to role loader copy current grants;
grant usage on schema raw.adzuna to role transformer;
grant select on all tables in schema raw.adzuna to role transformer;
grant select on future tables in schema raw.adzuna to role transformer;

-- ANALYTICS.ANALYTICS, owned by TRANSFORMER: dbt creates and replaces
-- everything in it.
create schema if not exists analytics.analytics;
grant ownership on schema analytics.analytics to role transformer copy current grants;

-- Service users: no password, key-pair auth only.
create user if not exists dbt_svc
    type = service
    default_role = transformer
    default_warehouse = transforming
    default_namespace = analytics.analytics
    rsa_public_key = 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEApIjEs/JYZR0PlFlrMc3Caf7W+VSr0aMk5GCEwkQFSBcRnmeSR2YtzSpg9mVelv5UM4CaIHNCS7dcIKGz0HZKtcX2mTwlsyqdQS03j1zJ3sF7VxtFvzOOSltm2IMFQiz2N6uy13kxbdHko66wwbguER+cHdgatqNgWEaTiNx8a5ZdTjb4Ufnmus371OT5N6mAsCRC0iiW2d85+pClurZNwweaB1Solatzp7USFBLxCt02ymnzKmG9F5KYXCfICzQKv1E1Zh9NfRXOWx2UygB/o2YD2/gcaaX5X7YppQX/AOu7kOlVmP1aRfAW2rNv3FCxlklrnGXPn1IlKKjT4JppVwIDAQAB';
grant role transformer to user dbt_svc;

create user if not exists loader_svc
    type = service
    default_role = loader
    default_warehouse = transforming
    default_namespace = raw.adzuna
    rsa_public_key = 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAycW3be5SdVEjBMQWMsniSiWtmwycW3sxWma1n+5qc2mJl7CJNnl8mPoUVcwbut4BkdjtU4mvtPm0fgwpIkGmy+tYorRQ9kv3iIOntutNmQ3Xm+WJSO3zbiQrxG+XqV5118S/sTa0uIKZAzMgfoW6iiEx2KK4qt+H0Y+MRAxnHADtRKyOxRh5Da2GkRQX70Br4dRtm2+/gHaR02mqWxww8SWqWiuVftDEuKhmETGMfLADWeMlvmjOK/aQo2NCLEVv7GqcRSQbKHd5JIRWpLcBwYE+bnYW2C3DG9i1Hcm5otfcAdBpNISiQGZd/U3VAvaKXlQN34X6Nl3Lp6fAae+EiQIDAQAB';
grant role loader to user loader_svc;
