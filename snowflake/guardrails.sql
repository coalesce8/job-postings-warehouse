-- Cost guardrails for the TRANSFORMING warehouse. Run after setup.sql, as
-- ACCOUNTADMIN, from a SQL file in a Workspace with Run All. Re-running is safe;
-- to change the quota later: alter resource monitor transforming_monthly set
-- credit_quota = <n>;
--
-- Expected use is ~1-2 credits a month (daily load + build, a few minutes on
-- X-Small at 1 credit/hour), so 10 leaves room for experimenting.
--
-- Resource monitors only cap warehouse compute. Storage, serverless features
-- and AI features (Cortex, CoCo) are billed separately: use Budgets for those.

use role accountadmin;

-- A full build takes about a minute; no statement should need 10. The default
-- is 48 hours.
alter warehouse transforming set
    statement_timeout_in_seconds = 600
    statement_queued_timeout_in_seconds = 600;

-- Monthly credit cap. Notify emails go to account admins who have verified
-- their email address and turned on notifications in their profile.
create resource monitor if not exists transforming_monthly with
    credit_quota = 10
    frequency = monthly
    start_timestamp = immediately
    triggers
        on 75 percent do notify
        on 100 percent do suspend              -- let running queries finish
        on 110 percent do suspend_immediate;   -- cancel them

alter warehouse transforming set resource_monitor = transforming_monthly;
