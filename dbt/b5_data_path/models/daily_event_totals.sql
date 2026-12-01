{{ config(materialized='b5_candidate_table') }}
{% if var('b5_convergence', false) %}
    {{ config(alias='daily_' ~ var('b5_silver_run')) }}
{% endif %}
{% set run_id = var('b5_silver_run') %}
{% if run_id is not string or not modules.re.fullmatch('[a-z0-9_]{1,40}', run_id) %}
    {% do exceptions.raise_compiler_error('Invalid B5 Silver run ID') %}
{% endif %}

with run as (
    select run_id, previous_run_id, config_sha256
    from {{ source('silver', 'b5_data_path_runs') }}
    where run_id = '{{ run_id }}'
),
events as (
    select run_id, event_id, (event_ts_utc at time zone 'UTC')::date as event_day, amount_minor
    from {{ source('silver', 'events_common') }}
    where source_id = 'rees46'
      and source_table = 'b2.app_events'
      and run_id in (select run_id from run union all select previous_run_id from run)
),
affected as (
    select distinct current.event_day
    from events current
    join run on current.run_id = run.run_id
    where not exists (
        select 1 from events previous
        where previous.run_id = run.previous_run_id and previous.event_id = current.event_id
    )
)
select e.event_day, count(*) as event_count, sum(e.amount_minor)::bigint as amount_minor_sum,
       run.config_sha256, run.run_id as refresh_run_id
from run
join events e on e.run_id = run.run_id
join affected a on a.event_day = e.event_day
group by e.event_day, run.config_sha256, run.run_id
