{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = 'event_sk',
    table_type = 'iceberg',
    partitioned_by = ['event_date'],
    s3_data_naming = 'schema_table_unique'
) }}

-- One row per public GitHub event: renamed, lightly cleaned, with common fields pulled from the payload.
-- No joins and no business logic beyond de-duplication (staging layer rule).
--
-- Semantic duplicates: some pushes appear as two PushEvents with different event_ids but the same
-- push_id, ref, head, before, actor, repo and timestamp (170 on 2026-09-27; likely at-least-once
-- delivery upstream). Silver de-duplicates on event_id only, so they survive until here.
-- Rule: for PushEvents keep one row per push_id (the smallest event_id, so reruns pick the same row).
-- Other event types are unique by event_id within a day.
--
-- Step 6.7: a table, not a view. As a view, every model and test that referenced it re-read ALL silver
-- history (including payload_json) and re-ran the de-duplication - ~30 full reads per dbt build,
-- 145 GB at 9 days of data. Now the de-duplication runs once, on the newest days only
-- (latest date in this table minus 2 days of lookback), and is merged in by event_sk.
-- Duplicates are always on the same day (same timestamp), so de-duplicating within the window is enough.
-- Partitioned by event_date so downstream models and tests can skip old days.
-- Changed logic or an old date reprocessed? Run with --full-refresh.
--
-- Step 6.8: event_id is NOT unique across days. GitHub numbers events in two independent ranges
-- (Push/Create/Delete-type events vs PR/issue-type events); by December the lower range had grown into
-- numbers the upper range used in September, so the same event_id names two different events
-- (3,647 ids on more than one day by 2026-12-05). Merging on event_id overwrote September rows with
-- December events. An event's identity is therefore (event_id, event_date) -> event_sk.

with source as (

    select * from {{ source('gharchive', 'silver_events') }}
    {% if is_incremental() %}
    where dt >= {{ incremental_cutoff('event_date') }}
    {% endif %}

),

cleaned as (

    select
        event_id,
        event_type,
        created_at                                    as event_ts,
        dt                                            as event_date,
        actor_id,
        actor_login,
        repo_id,
        nullif(repo_name, '')                         as repo_name,
        org_id,
        org_login,
        json_extract_scalar(payload_json, '$.action') as action,
        payload_json
    from source
    where is_public

),

ranked as (

    select
        *,
        row_number() over (
            partition by
                event_date,
                case
                    when event_type = 'PushEvent'
                        then concat('push:', json_extract_scalar(payload_json, '$.push_id'))
                    else concat('event:', event_id)
                end
            order by cast(event_id as bigint)
        ) as dup_rank
    from cleaned

)

select
    {{ surrogate_key(['event_id', 'event_date']) }} as event_sk,
    event_id,
    event_type,
    event_ts,
    event_date,
    actor_id,
    actor_login,
    repo_id,
    repo_name,
    org_id,
    org_login,
    action,
    payload_json
from ranked
where dup_rank = 1