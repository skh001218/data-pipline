{{ config(materialized='stage2_fixture_table') }}

-- 이번 세션 팩트의 귀속과 상태를 인덱스의 여섯 컬럼으로 옮긴다.
select
    session_key,
    session_start_date,
    first_event_ts,
    last_event_ts,
    last_event_date,
    session_status as status
from {{ ref('fct_sessions') }}
