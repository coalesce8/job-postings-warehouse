-- The end comes from the data, not the clock, so a rebuild gives the same rows
-- whichever day it runs: a week past the latest loaded pull date.
{% set end_date %}
    (select cast(max(pull_date) + interval '7 days' as date)
     from {{ source('adzuna', 'raw_pull_metadata') }})
{% endset %}

with spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2026-09-14' as date)",
        end_date=end_date
    ) }}
),

final as (
    select
        date_day::date as full_date,
        {{ date_key('date_day') }} as date_key,
        extract(day from date_day) as day_of_month,
        extract(month from date_day) as month_of_year,
        {{ month_name('date_day') }} as month_name,
        extract(quarter from date_day) as quarter_of_year,
        extract(year from date_day) as year_number,
        {{ day_of_week('date_day') }} as day_of_week,
        {{ day_name('date_day') }} as day_name,
        {{ day_of_week('date_day') }} in (0, 6) as is_weekend
    from spine
)

select * from final
