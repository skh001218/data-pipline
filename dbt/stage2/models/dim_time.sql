{{ config(materialized='stage2_fixture_table') }}

-- 관측 시각과 관계없이 UTC 하루의 분 키 0부터 1439까지 만든다.
select
    time_key,
    time_key / 60 as hour,
    time_key % 60 as minute
from generate_series(0, 1439) as minutes(time_key)
