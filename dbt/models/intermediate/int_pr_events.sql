{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = 'event_sk',
    table_type = 'iceberg',
    partitioned_by = ['event_date'],
    s3_data_naming = 'schema_table_unique'
) }}

-- One row per pull-request-related event, unified across 4 event types.
-- Every row carries the PR business key (base_repo_id, pr_number) and pr_sk = md5 of it (macro pr_sk),
-- so fact_pull_request can GROUP BY pr_sk without looking anything up.
--   PullRequestEvent / PullRequestReviewEvent / PullRequestReviewCommentEvent: number in payload.pull_request
--   IssueCommentEvent on a PR (payload.issue.pull_request present): number in payload.issue; no PR id or branches
--
-- Step 6.7: a table, not a view, so the JSON parsing runs once per new day instead of on every reference.
-- Step 6.8: merged on event_sk (event_id + event_date), because event_id repeats across days (see stg_events).

with pr_related as (

    select *
    from {{ ref('stg_events') }}
    where (
        event_type in ('PullRequestEvent', 'PullRequestReviewEvent', 'PullRequestReviewCommentEvent')
        or (event_type = 'IssueCommentEvent'
            and json_extract(payload_json, '$.issue.pull_request') is not null)
    )
    {% if is_incremental() %}
      and event_date >= {{ incremental_cutoff('event_date') }}
    {% endif %}

),

unified as (

    select
        event_sk,
        event_id,
        event_ts,
        event_date,
        event_type,
        case event_type
            when 'PullRequestEvent'              then 'pr_action'
            when 'PullRequestReviewEvent'        then 'review'
            when 'PullRequestReviewCommentEvent' then 'review_comment'
            when 'IssueCommentEvent'             then 'conversation_comment'
        end                                                                   as event_category,
        action,
        actor_id,
        actor_login,
        repo_id                                                               as base_repo_id,
        cast(coalesce(
            json_extract_scalar(payload_json, '$.pull_request.number'),
            json_extract_scalar(payload_json, '$.issue.number')
        ) as bigint)                                                          as pr_number,
        cast(json_extract_scalar(payload_json, '$.pull_request.id') as bigint)
                                                                              as pull_request_id,
        json_extract_scalar(payload_json, '$.pull_request.head.ref')          as head_ref,
        json_extract_scalar(payload_json, '$.pull_request.base.ref')          as base_ref,
        cast(json_extract_scalar(payload_json, '$.pull_request.head.repo.id') as bigint)
                                                                              as head_repo_id
    from pr_related

)

select
    {{ pr_sk('base_repo_id', 'pr_number') }} as pr_sk,
    *
from unified