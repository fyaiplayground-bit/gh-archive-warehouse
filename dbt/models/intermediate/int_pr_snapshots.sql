{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = 'pr_sk',
    table_type = 'iceberg',
    s3_data_naming = 'schema_table_unique'
) }}

-- One row per pull request that had at least one conversation comment in the data.
-- IssueCommentEvent payloads carry a full snapshot of the PR's underlying issue record
-- (PullRequestEvent payloads are trimmed), so comments tell us when the PR was created and by whom,
-- even if the PR was opened before our data window. Verified on 2026-09-27: 62/62 PRs with both an
-- 'opened' event and a comment had the same author and creation time in the snapshot.
--
-- Step 6.7: incremental. One row per PR is a summary over all of its comments, so new rows can't just be
-- appended. Each run: (1) summarise only the newest days' comments (latest snapshot date minus 2 days),
-- (2) read the existing rows of just those PRs, (3) combine: earliest of the two for creation time,
-- latest of the two for merged/closed time, and author/login/state from whichever snapshot is newer.
-- min / max / "newer wins" give the same answer as summarising all history at once, and re-running the
-- same days changes nothing (idempotent).

with comments as (

    select
        repo_id                                                                       as base_repo_id,
        cast(json_extract_scalar(payload_json, '$.issue.number') as bigint)           as pr_number,
        event_ts,
        cast(from_iso8601_timestamp(json_extract_scalar(payload_json, '$.issue.created_at')) as timestamp)
                                                                                      as pr_created_at,
        cast(json_extract_scalar(payload_json, '$.issue.user.id') as bigint)          as pr_author_id,
        json_extract_scalar(payload_json, '$.issue.user.login')                       as pr_author_login,
        cast(from_iso8601_timestamp(json_extract_scalar(payload_json, '$.issue.pull_request.merged_at')) as timestamp)
                                                                                      as merged_at,
        cast(from_iso8601_timestamp(json_extract_scalar(payload_json, '$.issue.closed_at')) as timestamp)
                                                                                      as closed_at,
        json_extract_scalar(payload_json, '$.issue.state')                            as state
    from {{ ref('stg_events') }}
    where event_type = 'IssueCommentEvent'
      and json_extract(payload_json, '$.issue.pull_request') is not null
      {% if is_incremental() %}
      and event_date >= {{ incremental_cutoff('cast(last_snapshot_at as date)') }}
      {% endif %}

),

new_snapshots as (

    select
        {{ pr_sk('base_repo_id', 'pr_number') }}  as pr_sk,
        base_repo_id,
        pr_number,
        min(pr_created_at)                        as pr_created_at,
        max_by(pr_author_id, event_ts)            as pr_author_id,
        max_by(pr_author_login, event_ts)         as pr_author_login,
        max(merged_at)                            as snapshot_merged_at,
        max(closed_at)                            as snapshot_closed_at,
        max_by(state, event_ts)                   as snapshot_state,
        max(event_ts)                             as last_snapshot_at
    from comments
    group by base_repo_id, pr_number

)

{% if is_incremental() %}

, existing as (

    select *
    from {{ this }}
    where pr_sk in (select pr_sk from new_snapshots)

)

select
    n.pr_sk,
    n.base_repo_id,
    n.pr_number,
    least(coalesce(n.pr_created_at, e.pr_created_at), coalesce(e.pr_created_at, n.pr_created_at))
                                                                        as pr_created_at,
    case when e.last_snapshot_at is null or n.last_snapshot_at >= e.last_snapshot_at
         then n.pr_author_id else e.pr_author_id end                    as pr_author_id,
    case when e.last_snapshot_at is null or n.last_snapshot_at >= e.last_snapshot_at
         then n.pr_author_login else e.pr_author_login end              as pr_author_login,
    greatest(coalesce(n.snapshot_merged_at, e.snapshot_merged_at), coalesce(e.snapshot_merged_at, n.snapshot_merged_at))
                                                                        as snapshot_merged_at,
    greatest(coalesce(n.snapshot_closed_at, e.snapshot_closed_at), coalesce(e.snapshot_closed_at, n.snapshot_closed_at))
                                                                        as snapshot_closed_at,
    case when e.last_snapshot_at is null or n.last_snapshot_at >= e.last_snapshot_at
         then n.snapshot_state else e.snapshot_state end                as snapshot_state,
    greatest(coalesce(n.last_snapshot_at, e.last_snapshot_at), coalesce(e.last_snapshot_at, n.last_snapshot_at))
                                                                        as last_snapshot_at
from new_snapshots n
left join existing e on n.pr_sk = e.pr_sk

{% else %}

select * from new_snapshots

{% endif %}