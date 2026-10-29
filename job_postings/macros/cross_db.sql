-- Adapter-specific SQL, so the project builds on DuckDB and Snowflake.
-- Each macro dispatches to <adapter>__<name>; add a new adapter by adding
-- its implementation next to the existing ones.


-- Parse a JSON array of strings, e.g. '["UK", "London"]'.
{% macro parse_json_string_array(expr) %}
    {{ return(adapter.dispatch('parse_json_string_array', 'job_postings')(expr)) }}
{% endmacro %}

{% macro duckdb__parse_json_string_array(expr) %}
    from_json({{ expr }}, '["VARCHAR"]')
{% endmacro %}

{% macro snowflake__parse_json_string_array(expr) %}
    parse_json({{ expr }})
{% endmacro %}


-- Element of an array from parse_json_string_array, as text. `index` is
-- 0-based on every adapter; out-of-range gives null.
{% macro array_element(array_expr, index) %}
    {{ return(adapter.dispatch('array_element', 'job_postings')(array_expr, index)) }}
{% endmacro %}

{% macro duckdb__array_element(array_expr, index) %}
    {{ array_expr }}[{{ index + 1 }}]
{% endmacro %}

{% macro snowflake__array_element(array_expr, index) %}
    {{ array_expr }}[{{ index }}]::varchar
{% endmacro %}


-- Naive local wall-clock timestamp in time zone `tz` -> naive UTC timestamp.
{% macro local_to_utc(tz, ts) %}
    {{ return(adapter.dispatch('local_to_utc', 'job_postings')(tz, ts)) }}
{% endmacro %}

{% macro duckdb__local_to_utc(tz, ts) %}
    {%- set guess -%}(timezone({{ tz }}, {{ ts }}) at time zone 'UTC'){%- endset -%}
    -- Ambiguous local times (clocks going back): DuckDB picks the later
    -- occurrence, Snowflake the earlier. Match Snowflake: if an hour before
    -- DuckDB's pick maps to the same wall-clock time, use that.
    case
        when (({{ guess }} - interval '1 hour') at time zone 'UTC')
            at time zone {{ tz }} = {{ ts }}
            then {{ guess }} - interval '1 hour'
        else {{ guess }}
    end
{% endmacro %}

{% macro snowflake__local_to_utc(tz, ts) %}
    convert_timezone({{ tz }}, 'UTC', {{ ts }})
{% endmacro %}


-- Join with a separator, skipping nulls (Snowflake's concat_ws returns null
-- if any argument is null; DuckDB's skips them).
{% macro concat_ws_skip_nulls(separator, exprs) %}
    {{ return(adapter.dispatch('concat_ws_skip_nulls', 'job_postings')(separator, exprs)) }}
{% endmacro %}

{% macro duckdb__concat_ws_skip_nulls(separator, exprs) %}
    concat_ws({{ separator }}, {{ exprs | join(', ') }})
{% endmacro %}

{% macro snowflake__concat_ws_skip_nulls(separator, exprs) %}
    array_to_string(array_construct_compact({{ exprs | join(', ') }}), {{ separator }})
{% endmacro %}


-- Date as an integer YYYYMMDD key. Plain arithmetic works everywhere.
{% macro date_key(expr) %}
    cast(
        extract(year from {{ expr }}) * 10000
        + extract(month from {{ expr }}) * 100
        + extract(day from {{ expr }})
        as integer
    )
{% endmacro %}


-- Day of week, 0 = Sunday ... 6 = Saturday.
{% macro day_of_week(expr) %}
    {{ return(adapter.dispatch('day_of_week', 'job_postings')(expr)) }}
{% endmacro %}

{% macro duckdb__day_of_week(expr) %}
    date_part('dow', {{ expr }})
{% endmacro %}

{% macro snowflake__day_of_week(expr) %}
    -- dayofweek() depends on the WEEK_START session parameter; the ISO
    -- version (Mon = 1 ... Sun = 7) doesn't.
    mod(dayofweekiso({{ expr }}), 7)
{% endmacro %}


-- Full English month name, e.g. 'January'.
{% macro month_name(expr) %}
    {{ return(adapter.dispatch('month_name', 'job_postings')(expr)) }}
{% endmacro %}

{% macro duckdb__month_name(expr) %}
    strftime({{ expr }}, '%B')
{% endmacro %}

{% macro snowflake__month_name(expr) %}
    to_char({{ expr }}, 'MMMM')
{% endmacro %}


-- Full English day name, e.g. 'Monday'.
{% macro day_name(expr) %}
    {{ return(adapter.dispatch('day_name', 'job_postings')(expr)) }}
{% endmacro %}

{% macro duckdb__day_name(expr) %}
    strftime({{ expr }}, '%A')
{% endmacro %}

{% macro snowflake__day_name(expr) %}
    -- dayname() only gives the three-letter abbreviation
    decode(
        dayname({{ expr }}),
        'Mon', 'Monday', 'Tue', 'Tuesday', 'Wed', 'Wednesday',
        'Thu', 'Thursday', 'Fri', 'Friday', 'Sat', 'Saturday',
        'Sun', 'Sunday'
    )
{% endmacro %}


-- Timestamp type without a time zone. Snowflake's plain `timestamp` follows
-- the TIMESTAMP_TYPE_MAPPING parameter, so name NTZ explicitly.
{% macro type_naive_timestamp() %}
    {{ return(adapter.dispatch('type_naive_timestamp', 'job_postings')()) }}
{% endmacro %}

{% macro duckdb__type_naive_timestamp() %}timestamp{% endmacro %}

{% macro snowflake__type_naive_timestamp() %}timestamp_ntz{% endmacro %}
