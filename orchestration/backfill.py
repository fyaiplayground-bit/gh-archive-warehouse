"""
backfill.py — Phase 2, Step 6.6: run the gharchive-daily workflow for a range of dates,
ONE DATE AT A TIME, and measure how much Athena data each run scanned.

Why a script: MWAA Serverless ignores max_active_runs, so nothing stops two runs from
overlapping (two dbt builds merging into the same tables). This script starts a date,
waits for it to finish, and only then starts the next. It stops at the first failure.

Scan measurement: in this pipeline only dbt uses Athena (Lambda and Glue don't), so the
sum of DataScannedInBytes for all queries in the 'gharchive' workgroup during a run's
time window = what that day's dbt build scanned. Don't run Athena queries by hand
while a backfill is running, or they'll be counted too.

Usage (Ubuntu; the laptop must stay awake for the whole run):
    AWS_PROFILE=gharchive python orchestration/backfill.py 2026-09-29 2026-10-05

Results: one line per date printed, and appended to orchestration/backfill_results.csv
"""

import argparse
import csv
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import boto3

REGION = "us-east-1"
WORKFLOW_ARN = "arn:aws:airflow-serverless:us-east-1:894566155139:workflow/gharchive-daily-JKPasmtXeE"
WORKGROUP = "gharchive"
FIRST_DAY = date(2026, 9, 27)          # first day in silver; used to count "days of data"
POLL_SECONDS = 30
TERMINAL_STATES = {"SUCCESS", "FAILED", "TIMEOUT", "STOPPED"}
RESULTS_CSV = Path(__file__).with_name("backfill_results.csv")
CSV_COLUMNS = ["date", "days_of_data", "state", "minutes", "athena_queries", "scanned_bytes", "scanned_gb", "run_id"]


def log(message: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {message}", flush=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Backfill gharchive-daily one date at a time.")
    parser.add_argument("start", help="First date, YYYY-MM-DD")
    parser.add_argument("end", help="Last date (inclusive), YYYY-MM-DD")
    args = parser.parse_args()
    try:
        args.start = date.fromisoformat(args.start)
        args.end = date.fromisoformat(args.end)
    except ValueError:
        parser.error("dates must look like 2026-09-29")
    if args.end < args.start:
        parser.error("end must not be before start")
    return args


def run_one_date(mwaa, day: str) -> tuple[str, str]:
    """Start the workflow for one date and wait until it finishes. Returns (state, run_id)."""
    run_id = mwaa.start_workflow_run(
        WorkflowArn=WORKFLOW_ARN, OverrideParameters={"run_date": day}
    )["RunId"]
    log(f"{day}: started run {run_id}")
    last_state = None
    while True:
        time.sleep(POLL_SECONDS)
        detail = mwaa.get_workflow_run(WorkflowArn=WORKFLOW_ARN, RunId=run_id)["RunDetail"]
        state = detail["RunState"]
        if state != last_state:
            log(f"{day}: {state}")
            last_state = state
        if state in TERMINAL_STATES:
            if detail.get("ErrorMessage"):
                log(f"{day}: error message: {detail['ErrorMessage']}")
            return state, run_id


def athena_scanned(athena, window_start: datetime, window_end: datetime) -> tuple[int, int]:
    """Sum DataScannedInBytes of all queries submitted in the workgroup during the window.
    ListQueryExecutions returns newest first, so stop paging once we reach older queries."""
    total_bytes, query_count, token = 0, 0, None
    while True:
        kwargs = {"WorkGroup": WORKGROUP, "MaxResults": 50}
        if token:
            kwargs["NextToken"] = token
        page = athena.list_query_executions(**kwargs)
        ids = page.get("QueryExecutionIds", [])
        if not ids:
            break
        reached_older = False
        for q in athena.batch_get_query_execution(QueryExecutionIds=ids)["QueryExecutions"]:
            submitted = q["Status"]["SubmissionDateTime"]
            if window_start <= submitted <= window_end:
                total_bytes += q.get("Statistics", {}).get("DataScannedInBytes", 0)
                query_count += 1
            elif submitted < window_start:
                reached_older = True
        token = page.get("NextToken")
        if reached_older or not token:
            break
    return total_bytes, query_count


def append_result(row: dict) -> None:
    new_file = not RESULTS_CSV.exists()
    with RESULTS_CSV.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        if new_file:
            writer.writeheader()
        writer.writerow(row)


def main() -> None:
    args = parse_args()
    session = boto3.Session(region_name=REGION)
    mwaa = session.client("mwaa-serverless")
    athena = session.client("athena")

    day = args.start
    while day <= args.end:
        iso = day.isoformat()
        window_start = datetime.now(timezone.utc)
        state, run_id = run_one_date(mwaa, iso)
        window_end = datetime.now(timezone.utc)
        minutes = (window_end - window_start).total_seconds() / 60

        time.sleep(10)  # let Athena finish recording the last queries' statistics
        scanned, queries = athena_scanned(athena, window_start, window_end)
        row = {
            "date": iso,
            "days_of_data": (day - FIRST_DAY).days + 1,
            "state": state,
            "minutes": round(minutes, 1),
            "athena_queries": queries,
            "scanned_bytes": scanned,
            "scanned_gb": round(scanned / 1e9, 2),
            "run_id": run_id,
        }
        append_result(row)
        log(f"RESULT {iso}: {state}, {row['minutes']} min, {queries} queries, {row['scanned_gb']} GB scanned "
            f"({row['days_of_data']} days of data)")

        if state != "SUCCESS":
            log(f"Stopping: {iso} ended in {state}. Fix it, then rerun from {iso}.")
            sys.exit(1)
        day += timedelta(days=1)

    log(f"Done. Results in {RESULTS_CSV}")


if __name__ == "__main__":
    main()